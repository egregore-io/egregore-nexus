// @vitest-environment node
import { createHash } from "node:crypto";
import { applyGatewayDurableTestSchema, mirrorTestProjectionEvent, seedTestIdentity, seedTestRuntime } from "@server/store/tests/durableTestSchema";
import { createServer, type Server } from "node:http";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import type { AddressInfo } from "node:net";
import type { Client } from "@libsql/client";
import { afterEach, describe, expect, it, vi } from "vitest";

import { isLocalOperatorCaller } from "@server/auth/webAuthMode";
import { handle } from "@server/api/router";
import { GatewayError, type CommandIntentSender, type GatewayCallerIdentity } from "@server/api/http";
import { COMMAND_KINDS } from "@server/command/ingress";
import type { callDaemonQuery } from "@server/daemon/ipc";
import { applyCanonicalProjection, type CanonicalProjectionEvent } from "@server/projection/apply";
import {
  canonicalDmHistory,
  canonicalThreadHeader,
  canonicalThreadHistory,
  canonicalThreadMembers,
} from "@server/read/canonical";
import { GatewayChangeBus } from "@server/store/changeBus";
import { createGatewayStore } from "@server/store/client";
import { Kind, Locality, Tier, type SendRequest } from "@shared/types";
import { PEER_BUS_RPC_METHODS, PeerBusBridge } from "./busBridge";
import { PeerDeliveryFailureReporter, failureReportId } from "./deliveryFailure";
import { PeerLinkManager } from "./manager";
import { PEER_WS_PATH } from "./protocol";
import { bindPeerDmDelivery, getPeerLink } from "./store";

interface LocalThreadState {
  threadId: string;
  name: string;
  members: Set<string>;
}

interface BusNodeHarness {
  name: string;
  operatorName: string;
  db: Client;
  bus: GatewayChangeBus;
  manager: PeerLinkManager;
  bridge: PeerBusBridge;
  commands: CommandIntentSender;
  threads: Map<string, LocalThreadState>;
  receivedDms: Array<{
    to: string;
    toAgentId?: string;
    from: string;
    body: string;
    caller?: GatewayCallerIdentity;
    metadata?: Record<string, unknown>;
  }>;
  threadCommandCallers: Array<{
    kind: string;
    thread: string;
    caller?: GatewayCallerIdentity;
  }>;
  server: Server;
  url: string;
  port: number;
  startServer: (port?: number) => Promise<void>;
  stopServer: () => Promise<void>;
  close: () => Promise<void>;
}

const harnesses: BusNodeHarness[] = [];

afterEach(async () => {
  while (harnesses.length > 0) {
    const h = harnesses.pop()!;
    await h.close().catch(() => undefined);
  }
});

async function createBusNode(
  name: string,
  operatorName: string,
  options: { allowTalkMode?: boolean; consumerQuery?: typeof callDaemonQuery } = {},
): Promise<BusNodeHarness> {
  const folder = await mkdtemp(join(tmpdir(), `nexus-peer-bus-${name}-`));
  const db = await createGatewayStore({ url: pathToFileURL(join(folder, "peer.sqlite")).href });
  await applyGatewayDurableTestSchema(db);
  const bus = new GatewayChangeBus();
  const threads = new Map<string, LocalThreadState>();
  const receivedDms: BusNodeHarness["receivedDms"] = [];
  const threadCommandCallers: BusNodeHarness["threadCommandCallers"] = [];
  const seenIdempotencyKeys = new Map<string, string>();
  let seq = 0;
  let msgSeq = 0;

  const manager = new PeerLinkManager({
    db: () => db,
    localNodeName: name,
    nexusHome: folder,
    machineIdReader: () => `test-machine-${folder}`,
    ...(options.allowTalkMode !== undefined ? { allowTalkMode: options.allowTalkMode } : {}),
    changeBus: bus,
    reconnectInitialMs: 60,
    reconnectMaxMs: 150,
    pingIntervalMs: 5_000,
    rosterDebounceMs: 15,
  });
  await manager.start();

  // Simulated local daemon command worker that commits canonical projection events
  // and runs `bridge.onLocalMessageAccepted` inside `afterReceipt`, matching headless.ts.
  let bridge!: PeerBusBridge;
  const projectEvent = async (
    kind: CanonicalProjectionEvent["kind"],
    payload: Record<string, unknown>,
  ): Promise<void> => {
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
    await mirrorTestProjectionEvent(db, event);
    const applied = await applyCanonicalProjection(db, event);
    if (applied === "applied" && kind === "message.accepted") {
      await bridge.onLocalMessageAccepted(event);
    }
  };

  const commands: CommandIntentSender = {
    async submit<T = unknown>(
      kind: string,
      req: unknown,
      caller?: GatewayCallerIdentity,
      opts?: { idempotencyKey?: string },
    ): Promise<T> {
      const p = (req ?? {}) as Record<string, unknown>;
      if (kind === COMMAND_KINDS.threadCreate) {
        const threadName = String(p.name ?? "");
        threadCommandCallers.push({ kind, thread: threadName, caller });
        if (threads.has(threadName)) {
          throw new GatewayError(409, `thread already exists: ${threadName}`);
        }
        const threadId = `th_${name}_${threadName}`;
        const members = new Set<string>();
        if (caller?.name) members.add(caller.name);
        for (const m of Array.isArray(p.members) ? p.members : []) {
          if (typeof m === "string" && m.trim()) members.add(m.trim());
        }
        threads.set(threadName, { threadId, name: threadName, members });
        await projectEvent("thread.declared", { threadId, name: threadName, createdAt: Date.now() });
        await projectEvent("thread.membership.changed", {
          threadId,
          name: threadName,
          members: [...members],
        });
        return null as T;
      }

      if (kind === COMMAND_KINDS.threadAddMember) {
        const threadName = String(p.name ?? "");
        const member = String(p.member ?? "");
        threadCommandCallers.push({ kind, thread: threadName, caller });
        const row = threads.get(threadName);
        if (!row) throw new GatewayError(404, `thread not found: ${threadName}`);
        if (typeof p.expectedThreadId === "string" && p.expectedThreadId !== row.threadId) {
          throw new GatewayError(409, `expectedThreadId mismatch: ${p.expectedThreadId}`);
        }
        row.members.add(member);
        await projectEvent("thread.membership.changed", {
          threadId: row.threadId,
          name: threadName,
          members: [...row.members],
        });
        return null as T;
      }

      if (kind === COMMAND_KINDS.threadRemoveMember) {
        const threadName = String(p.name ?? "");
        const member = String(p.member ?? "");
        threadCommandCallers.push({ kind, thread: threadName, caller });
        const row = threads.get(threadName);
        if (!row) throw new GatewayError(404, `thread not found: ${threadName}`);
        if (typeof p.expectedThreadId === "string" && p.expectedThreadId !== row.threadId) {
          throw new GatewayError(409, `expectedThreadId mismatch: ${p.expectedThreadId}`);
        }
        row.members.delete(member);
        await projectEvent("thread.membership.changed", {
          threadId: row.threadId,
          name: threadName,
          members: [...row.members],
        });
        return null as T;
      }

      if (kind === COMMAND_KINDS.messagePostSend) {
        const sendReq = req as SendRequest & { expectedThreadId?: string };
        const idemKey = opts?.idempotencyKey ?? sendReq.idempotencyKey;
        if (idemKey && seenIdempotencyKeys.has(idemKey)) {
          return { messageId: seenIdempotencyKeys.get(idemKey)! } as T;
        }
        msgSeq += 1;
        const messageId = `m_${name}_${msgSeq}`;
        const fromName = caller?.name ?? operatorName;
        const createdAt = Date.now();

        if (sendReq.to.verb === "post") {
          const row = threads.get(sendReq.to.thread);
          if (!row) throw new GatewayError(404, `thread not found: ${sendReq.to.thread}`);
          if (sendReq.expectedThreadId && sendReq.expectedThreadId !== row.threadId) {
            throw new GatewayError(409, `expectedThreadId mismatch: ${sendReq.expectedThreadId}`);
          }
          if (idemKey) seenIdempotencyKeys.set(idemKey, messageId);
          await projectEvent("message.accepted", {
            messageId,
            scope: "thread",
            fromName,
            fromAgentId: caller?.agentId,
            toName: row.name,
            threadId: row.threadId,
            summary: sendReq.summary,
            body: sendReq.body,
            mention: sendReq.mention ?? [],
            metadata: sendReq.metadata ?? {},
            provenance: {
              from: fromName,
              kind: caller?.kind ?? Kind.Human,
              locality: caller?.locality ?? Locality.Local,
              thread: row.name,
            },
            createdAt,
          });
          return { messageId } as T;
        }

        if (sendReq.to.verb === "dm") {
          const targetAgentId = sendReq.to.agentId;
          const targetName = sendReq.to.name;
          // Resolve local identity if present; otherwise accept qualified remote `name@node`
          // (matching `nexus-bus` router.rs) or reject with 404.
          let resolvedName = targetName;
          let resolvedAgentId = targetAgentId;
          if (targetAgentId) {
            const byId = await db.execute({
              sql: "SELECT agent_id, name FROM identities_directory_v1 WHERE agent_id = ? LIMIT 1",
              args: [targetAgentId],
            });
            if (byId.rows[0]) {
              resolvedAgentId = String(byId.rows[0].agent_id);
              resolvedName = String(byId.rows[0].name);
            } else {
              throw new GatewayError(404, `agent not found: ${targetAgentId}`);
            }
          } else if (targetName) {
            const byName = await db.execute({
              sql: "SELECT agent_id, name FROM identities_directory_v1 WHERE name = ? LIMIT 1",
              args: [targetName],
            });
            if (byName.rows[0]) {
              resolvedAgentId = String(byName.rows[0].agent_id);
              resolvedName = String(byName.rows[0].name);
            } else if (!targetName.includes("@") && targetName !== "operator") {
              throw new GatewayError(404, `member not found: ${targetName}`);
            }
          }
          if (idemKey) seenIdempotencyKeys.set(idemKey, messageId);
          receivedDms.push({
            to: resolvedName ?? resolvedAgentId ?? "unknown",
            toAgentId: sendReq.to.agentId,
            from: fromName,
            body: sendReq.body,
            caller,
            metadata: sendReq.metadata,
          });
          await projectEvent("message.accepted", {
            messageId,
            scope: "dm",
            fromName,
            fromAgentId: caller?.agentId,
            toName: resolvedName,
            toAgentId: resolvedAgentId,
            summary: sendReq.summary,
            body: sendReq.body,
            mention: sendReq.mention ?? [],
            metadata: sendReq.metadata ?? {},
            provenance: {
              from: fromName,
              kind: caller?.kind ?? Kind.Agent,
              locality: caller?.locality ?? Locality.Local,
            },
            createdAt,
          });
          return { messageId } as T;
        }
      }

      throw new GatewayError(500, `unhandled test command: ${kind}`);
    },
  };

  bridge = new PeerBusBridge({
    manager,
    consumerQuery: options.consumerQuery,
    db: () => db,
    commands,
    changeBus: bus,
    localOperatorName: () => operatorName,
  });
  bridge.register();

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

  const harness: BusNodeHarness = {
    name,
    operatorName,
    db,
    bus,
    manager,
    bridge,
    commands,
    threads,
    receivedDms,
    threadCommandCallers,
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
      await new Promise<void>((resolve) => harness.server.close(() => resolve()));
    },
    async close() {
      bridge.stop();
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
  agent: { agentId: string; name: string; harness?: string; status?: string },
): Promise<void> {
  const now = Date.now();
  await seedTestIdentity(db, {
    agentId: agent.agentId, name: agent.name, owner: "owner", role: "agent", tier: "agent",
    metadataJson: JSON.stringify({ kind: "local.agent", defaultHarness: agent.harness ?? "claude" }),
    updatedAt: now,
  });
  await seedTestRuntime(db, {
    runtimeId: `rt_${agent.agentId}`, agentId: agent.agentId, sessionId: `s_${agent.agentId}`,
    harness: agent.harness ?? "claude", mode: "headless", backend: "acp", cwd: "/workspace", status: agent.status ?? "online", updatedAt: now,
  });
}

async function waitFor(predicate: () => Promise<boolean> | boolean, timeoutMs = 4_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  throw new Error(`condition not met within ${timeoutMs}ms`);
}

function routerDepsFor(node: BusNodeHarness) {
  return {
    db: async () => {
      throw new Error("legacy read DB should not be queried");
    },
    canonicalDb: () => node.db,
    commands: node.commands,
    peerLinks: () => node.manager,
    peerBus: () => node.bridge,
  };
}

function humanCaller(name: string): GatewayCallerIdentity {
  return {
    id: `human:${name}`,
    name,
    project: "default",
    kind: Kind.Human,
    locality: Locality.Local,
    tier: Tier.Admin,
    sessionId: "local-operator",
    runtimeId: "local-operator",
    credentialFacet: "local",
  };
}

async function connectPair(
  desk: BusNodeHarness,
  box2: BusNodeHarness,
  mode: "owner" | "talk" = "owner",
): Promise<void> {
  const inbound = await box2.manager.createInboundLink("desk", undefined, mode);
  await desk.manager.addOutboundLink("box2", box2.url, inbound.token, mode);
  await waitFor(() => desk.manager.isPeerConnected("box2") && box2.manager.isPeerConnected("desk"));
  await box2.manager.syncLocalRosterNow(true);
  await desk.manager.syncLocalRosterNow(true);
}

describe("PeerBusBridge (two-node shared channels, membership sync, and name@node DMs)", () => {
  it("delivers opaque bytes to the peer and exposes only unexpired visible status keys", async () => {
    const future = Date.now() + 60000;
    const visible = { key: "a_ok", payload: "AA==", expiresAt: future, sequence: 7 };
    const consumerQuery = vi.fn(async (method: string) => method === "bus.send" ? { id: "accepted" } : {
      cursor: 9, deliveries: [visible, { ...visible, key: "a_hidden", sequence: 8 },
        { ...visible, expiresAt: 1, sequence: 9 }],
    });
    const desk = await createBusNode("desk", "owner");
    const box2 = await createBusNode("box2", "operator", {
      consumerQuery: consumerQuery as unknown as typeof callDaemonQuery,
    });
    await seedLocalAgent(box2.db, { agentId: "a_ok", name: "worker" });
    await seedLocalAgent(box2.db, { agentId: "a_hidden", name: "hidden" });
    await connectPair(desk, box2);
    await box2.manager.setVisibility("desk", "a_ok");
    const post = (op: string, body: unknown) => desk.manager.callRpc("box2", "bus." + op, {
      from: "alice", kind: "agent", body,
    });
    const envelope = { to: "worker", payload: "AP+A", headers: { k: "opaque" } };
    expect(await post("send", envelope)).toEqual({ id: "accepted" });
    expect(consumerQuery).toHaveBeenCalledWith("bus.send", expect.objectContaining({
      ...envelope, targetAgentId: "a_ok",
    }), expect.objectContaining({ name: "alice@desk", access: "peer", tier: "agent" }));
    await expect(post("send", { ...envelope, to: "hidden" })).rejects.toMatchObject({ status: 404 });
    await expect(post("receive", { name: "worker" })).rejects.toMatchObject({ status: 403 });
    expect(await post("receive", { channel: "sys.agent.status" })).toEqual({
      deliveries: [{ ...visible, origin: "nexus@box2" }], cursor: 9,
    });
    await expect(post("send", { channel: "shared", payload: "YQ==" })).rejects.toMatchObject({ status: 403 });
    await expect(post("receive", { channel: "shared" })).rejects.toMatchObject({ status: 403 });
    expect(consumerQuery).toHaveBeenCalledTimes(2);
  });

  it("forwards opaque channel traffic on unrestricted owner links only", async () => {
    const consumerQuery = vi.fn(async (method: string) => method === "bus.send"
      ? { id: "accepted" } : { cursor: 4, deliveries: [] });
    const desk = await createBusNode("desk", "owner");
    const box2 = await createBusNode("box2", "operator", {
      consumerQuery: consumerQuery as unknown as typeof callDaemonQuery,
    });
    await connectPair(desk, box2);
    const post = (op: string, body: unknown) => desk.manager.callRpc("box2", "bus." + op, {
      from: "alice", kind: "agent", body,
    });
    const envelope = { channel: "shared", key: "k", payload: "AP+A", headers: { x: "opaque" } };
    expect(await post("send", envelope)).toEqual({ id: "accepted" });
    expect(consumerQuery).toHaveBeenCalledWith("bus.send", expect.objectContaining(envelope),
      expect.objectContaining({ name: "alice@desk", access: "peer" }));
    expect(await post("receive", { channel: "shared", cursor: 4 })).toEqual({ cursor: 4, deliveries: [] });
    await expect(post("send", { ...envelope, channel: "sys.agent.status" })).rejects.toMatchObject({ status: 403 });
    await expect(post("receive", { name: "alice" })).rejects.toMatchObject({ status: 403 });
    expect(consumerQuery).toHaveBeenCalledTimes(2);
  });

  it("a committed two-node DM keeps its receipt while a later terminal error returns a separate exact-sender notification", async () => {
    const desk = await createBusNode("desk", "owner", { allowTalkMode: true });
    const box2 = await createBusNode("box2", "operator", { allowTalkMode: true });
    await seedLocalAgent(desk.db, { agentId: "a_sender", name: "sender" });
    await seedLocalAgent(box2.db, { agentId: "a_receiver", name: "receiver" });
    await connectPair(desk, box2, "talk");
    await waitFor(async () => (await desk.db.execute("SELECT 1 FROM gateway_peer_remote_agents WHERE agent_id = 'a_receiver'")).rows.length === 1);
    const notifications: Array<{ request: unknown; caller?: GatewayCallerIdentity }> = [];
    const submit = desk.commands.submit;
    desk.commands.submit = async <T>(kind: string, req: unknown, caller?: GatewayCallerIdentity, opts?: { idempotencyKey?: string }): Promise<T> => {
      if (kind !== COMMAND_KINDS.notificationSend) return submit<T>(kind, req, caller, opts);
      notifications.push({ request: req, caller });
      return { messageId: "m_failure_notice" } as T;
    };
    const ack = await desk.bridge.trySendRemoteDm({
      to: { verb: "dm", name: "receiver@box2", agentId: "a_receiver" }, body: "committed payload",
    }, { name: "sender", project: "default", kind: Kind.Agent, agentId: "a_sender", tier: Tier.Agent }, "t1032-original");
    expect(ack?.messageId).toBeTruthy();
    expect(notifications).toHaveLength(0);
    const original = await desk.db.execute({ sql: "SELECT * FROM gateway_peer_dm_deliveries WHERE local_message_id = ?", args: [ack!.messageId] });
    const remoteId = String(original.rows[0]!.remote_message_id);
    await applyCanonicalProjection(box2.db, {
      version: 1, daemonEpoch: "t1032-terminal-error", seq: 1, eventId: "t1032-error", occurredAt: Date.now(), kind: "delivery.settled",
      payload: { messageId: remoteId, recipientAgentId: "a_receiver", recipientSessionId: "s_a_receiver", attempt: 1,
        state: "error", errorCode: "inject_failed", errorReason: "PRIVATE_PROVIDER_ERROR" },
    });
    await waitFor(() => notifications.length === 1);
    const notice = notifications[0]!.request as { target: unknown; body: string };
    expect(notice.target).toEqual({ kind: "agent", agentId: "a_sender" });
    expect(JSON.parse(notice.body)).toMatchObject({ localMessageId: ack!.messageId, remoteMessageId: remoteId, errorCode: "receiver_delivery_failed" });
    expect(notice.body).not.toContain("PRIVATE_PROVIDER_ERROR");
    expect(notifications[0]!.caller?.kind).toBe(Kind.Notification);
    expect(box2.receivedDms).toHaveLength(1);
    expect((await desk.db.execute({ sql: "SELECT remote_message_id FROM gateway_peer_dm_deliveries WHERE local_message_id = ?", args: [ack!.messageId] })).rows[0]!.remote_message_id).toBe(remoteId);
  });

  it("deterministic precommit refusals are typed and sanitized; unknown acceptance failures remain uncertain", async () => {
    const desk = await createBusNode("desk", "owner");
    const box2 = await createBusNode("box2", "operator");
    await seedLocalAgent(box2.db, { agentId: "a_receiver", name: "receiver" });
    await connectPair(desk, box2);
    const submit = box2.commands.submit;
    let error = new GatewayError(400, "PRIVATE_DETAIL");
    box2.commands.submit = async <T>(kind: string, req: unknown, caller?: GatewayCallerIdentity, opts?: { idempotencyKey?: string }): Promise<T> => {
      if (kind === COMMAND_KINDS.messagePostSend) throw error;
      return submit<T>(kind, req, caller, opts);
    };
    for (const [code, expected, status] of [[400, "dm_invalid_request", 400], [-32602, "dm_invalid_request", 400],
      [403, "dm_forbidden", 403], [-32007, "dm_hook_rejected", 409], [-32603, "peer_delivery_uncertain", 504]] as const) {
      error = new GatewayError(code, "PRIVATE_DETAIL");
      await expect(desk.manager.callRpcForGeneration("box2", 1, "bus.dm.send", {
        deliveryId: `refusal_${code}`, originNode: "desk", via: ["desk"], from: "owner", fromKind: "human",
        toAgentId: "a_receiver", body: "refused before commit",
      })).rejects.toMatchObject({ code: expected, status, message: expect.not.stringContaining("PRIVATE_DETAIL") });
    }
    expect(box2.receivedDms).toHaveLength(0);
  });

  it("auto-shares a thread when adding a remote agent, mirrors posts bidirectionally without loops, and syncs member removal", async () => {
    const desk = await createBusNode("desk", "owner");
    const box2 = await createBusNode("box2", "operator");
    await seedLocalAgent(box2.db, { agentId: "a_box2_claude", name: "claude", harness: "claude" });
    await connectPair(desk, box2);

    await waitFor(async () => {
      const members = await desk.db.execute("SELECT 1 FROM gateway_peer_remote_agents WHERE agent_id = 'a_box2_claude'");
      return members.rows.length === 1;
    });

    // 1. Create #remote locally on desk, then add remote agent `claude@box2` via REST.
    const createRes = await handle(
      {
        method: "POST",
        path: "/api/v1/threads",
        query: {},
        headers: {},
        caller: humanCaller("owner"),
        body: { name: "remote" },
      },
      routerDepsFor(desk),
    );
    expect(createRes.status).toBe(201);

    const addMemberRes = await handle(
      {
        method: "POST",
        path: "/api/v1/threads/remote/members",
        query: {},
        headers: {},
        caller: humanCaller("owner"),
        body: { member: "claude@box2" },
      },
      routerDepsFor(desk),
    );
    expect(addMemberRes.status).toBe(201);

    // Desk thread lists `claude@box2` with remote presence; box2 auto-created #remote and added `claude`.
    const deskMembers = await canonicalThreadMembers(desk.db, "remote");
    expect(deskMembers?.members).toContain("claude@box2");
    const deskHeader = await canonicalThreadHeader(desk.db, "remote");
    const remoteHeaderMember = deskHeader?.members.find((m) => m.name === "claude@box2");
    expect(remoteHeaderMember).toMatchObject({
      name: "claude@box2",
      kind: "trusted.agent",
      agent: "claude",
      presence: "online",
    });

    const box2Members = await canonicalThreadMembers(box2.db, "remote");
    expect(box2Members?.members).toContain("claude");

    const sharedList = await handle(
      {
        method: "GET",
        path: "/api/v1/links/box2/threads",
        query: {},
        headers: {},
        caller: humanCaller("owner"),
      },
      routerDepsFor(desk),
    );
    expect(sharedList.status).toBe(200);
    expect((sharedList.body as { threads: Array<{ threadName: string }> }).threads.map((t) => t.threadName)).toEqual([
      "remote",
    ]);

    // 2. Owner posts in #remote on desk -> mirrors to box2 as `owner@desk` and NEVER loops back.
    const postRes = await handle(
      {
        method: "POST",
        path: "/api/v1/messages",
        query: {},
        headers: {},
        caller: humanCaller("owner"),
        body: { to: { verb: "post", thread: "remote" }, body: "hello from desk" },
      },
      routerDepsFor(desk),
    );
    expect(postRes.status).toBe(201);

    await waitFor(async () => {
      const page = await canonicalThreadHistory(box2.db, "remote", { limit: 20 });
      return page.rows.some((r) => r.body === "hello from desk");
    });

    // Give any buggy echo ample time to arrive and confirm exact single copy on each side.
    await new Promise((resolve) => setTimeout(resolve, 120));
    const box2AfterDeskPost = await canonicalThreadHistory(box2.db, "remote", { limit: 20 });
    expect(box2AfterDeskPost.rows).toHaveLength(1);
    expect(box2AfterDeskPost.rows[0]).toMatchObject({
      from: "owner@desk",
      body: "hello from desk",
    });
    const deskAfterDeskPost = await canonicalThreadHistory(desk.db, "remote", { limit: 20 });
    expect(deskAfterDeskPost.rows).toHaveLength(1);

    // 3. Claude replies in #remote on box2 via proved REST post -> mirrors back to desk as `claude@box2`, zero loop.
    const replyRes = await handle(
      {
        method: "POST",
        path: "/api/v1/messages",
        query: {},
        headers: {},
        caller: {
          id: "agent:a_box2_claude",
          name: "claude",
          agentId: "a_box2_claude",
          project: "default",
          kind: Kind.Agent,
          locality: Locality.Local,
          tier: Tier.Agent,
        },
        body: { to: { verb: "post", thread: "remote" }, body: "reply from box2 claude" },
      },
      routerDepsFor(box2),
    );
    expect(replyRes.status).toBe(201);

    await waitFor(async () => {
      const page = await canonicalThreadHistory(desk.db, "remote", { limit: 20 });
      return page.rows.some((r) => r.body === "reply from box2 claude");
    });

    await new Promise((resolve) => setTimeout(resolve, 120));
    const deskAfterReply = await canonicalThreadHistory(desk.db, "remote", { limit: 20 });
    expect(deskAfterReply.rows).toHaveLength(2);
    expect(deskAfterReply.rows[1]).toMatchObject({
      from: "claude@box2",
      body: "reply from box2 claude",
    });
    const box2AfterReply = await canonicalThreadHistory(box2.db, "remote", { limit: 20 });
    expect(box2AfterReply.rows).toHaveLength(2);

    // 4. Legacy `bus.deliver` thread frames are refused even on a shared thread, and duplicate
    //    scoped `bus.thread.deliver` RPC calls with the same `deliveryId` are idempotently ignored.
    const deskRemoteThreadId = desk.threads.get("remote")!.threadId;
    const box2RemoteThreadId = box2.threads.get("remote")!.threadId;
    desk.manager.sendBusDeliver("box2", {
      deliveryId: "legacy_thread_bypass_1",
      kind: "thread",
      originNode: "desk",
      via: ["desk"],
      payload: {
        thread: "remote",
        from: "owner",
        fromQualified: "owner@desk",
        body: "legacy-bypass-must-not-deliver",
        createdAt: Date.now(),
      },
    });
    await new Promise((resolve) => setTimeout(resolve, 100));
    const box2AfterLegacy = await canonicalThreadHistory(box2.db, "remote", { limit: 20 });
    expect(box2AfterLegacy.rows.some((r) => r.body === "legacy-bypass-must-not-deliver")).toBe(false);

    // Missing `expectedRemoteThreadId` or `originThreadId` on `bus.thread.deliver` must fail closed (409).
    await expect(
      desk.manager.callRpc("box2", "bus.thread.deliver", {
        deliveryId: "missing_ids_1",
        originNode: "desk",
        via: ["desk"],
        thread: "remote",
        from: "owner",
        body: "missing-ids-must-fail",
      }),
    ).rejects.toMatchObject({ code: "thread_identity_mismatch", status: 409 });

    const dupPayload = {
      deliveryId: "dup_delivery_1",
      originNode: "desk",
      via: ["desk"],
      thread: "remote",
      originThreadId: deskRemoteThreadId,
      expectedRemoteThreadId: box2RemoteThreadId,
      from: "owner",
      fromQualified: "owner@desk",
      body: "dedupe-check",
      createdAt: Date.now(),
    };
    const firstDup = await desk.manager.callRpc<{ ok: boolean; messageId: string }>(
      "box2",
      "bus.thread.deliver",
      dupPayload,
    );
    const secondDup = await desk.manager.callRpc<{ ok: boolean; messageId: string }>(
      "box2",
      "bus.thread.deliver",
      dupPayload,
    );
    expect(firstDup.messageId).toBe(secondDup.messageId);
    const box2AfterDup = await canonicalThreadHistory(box2.db, "remote", { limit: 20 });
    expect(box2AfterDup.rows.filter((r) => r.body === "dedupe-check")).toHaveLength(1);

    // 5. Removing `claude@box2` from #remote on desk syncs removal to box2.
    const removeRes = await handle(
      {
        method: "DELETE",
        path: "/api/v1/threads/remote/members/claude@box2",
        query: {},
        headers: {},
        caller: humanCaller("owner"),
      },
      routerDepsFor(desk),
    );
    expect(removeRes.status).toBe(200);
    expect((await canonicalThreadMembers(desk.db, "remote"))?.members).not.toContain("claude@box2");
    expect((await canonicalThreadMembers(box2.db, "remote"))?.members).not.toContain("claude");
  });

  it("enforces border isolation: unshared local threads never mirror and reject forged inbound frames", async () => {
    const desk = await createBusNode("desk", "owner");
    const box2 = await createBusNode("box2", "operator");
    await connectPair(desk, box2);

    await desk.commands.submit(
      COMMAND_KINDS.threadCreate,
      { name: "private" },
      humanCaller("owner"),
    );
    await box2.commands.submit(
      COMMAND_KINDS.threadCreate,
      { name: "private" },
      humanCaller("operator"),
    );

    // Outbound post in unshared #private must NOT cross the link.
    await desk.commands.submit(
      COMMAND_KINDS.messagePostSend,
      { to: { verb: "post", thread: "private" }, body: "local-only secret" },
      humanCaller("owner"),
    );

    // Forged inbound `bus.deliver` targeting unshared #private on box2 must be dropped.
    desk.manager.sendBusDeliver("box2", {
      deliveryId: "forged_private_1",
      kind: "thread",
      originNode: "desk",
      via: ["desk"],
      payload: {
        thread: "private",
        from: "owner",
        fromQualified: "owner@desk",
        body: "forged injection",
        createdAt: Date.now(),
      },
    });

    await new Promise((resolve) => setTimeout(resolve, 120));
    const box2Private = await canonicalThreadHistory(box2.db, "private", { limit: 20 });
    expect(box2Private.rows).toHaveLength(0);

    // Attempting to share `"private"` when box2 ALREADY has an unshared local `"private"` thread
    // MUST be rejected (409 unapproved_thread_collision) — never enroll a colliding local name!
    const collideShare = await handle(
      {
        method: "POST",
        path: "/api/v1/links/box2/threads",
        query: {},
        headers: {},
        caller: humanCaller("owner"),
        body: { thread: "private" },
      },
      routerDepsFor(desk),
    );
    expect(collideShare.status).toBe(409);

    // Explicit share & unshare on a fresh non-colliding thread succeeds and pins immutable thread_id.
    await desk.commands.submit(
      COMMAND_KINDS.threadCreate,
      { name: "team-sync" },
      humanCaller("owner"),
    );
    const shareRes = await handle(
      {
        method: "POST",
        path: "/api/v1/links/box2/threads",
        query: {},
        headers: {},
        caller: humanCaller("owner"),
        body: { thread: "team-sync" },
      },
      routerDepsFor(desk),
    );
    expect(shareRes.status).toBe(201);

    // Deleting & recreating `team-sync` on box2 with a new immutable thread_id breaks the old share!
    await box2.db.execute("UPDATE core_shared_threads_v1 SET thread_id = 'th_box2_recreated' WHERE name = 'team-sync'");
    await expect(
      desk.manager.callRpc("box2", "bus.thread.deliver", {
        deliveryId: "post_after_recreate",
        originNode: "desk",
        via: ["desk"],
        thread: "team-sync",
        from: "owner",
        body: "must not attach to recreated thread",
      }),
    ).rejects.toMatchObject({ code: "thread_identity_mismatch", status: 409 });

    const unshareRes = await handle(
      {
        method: "DELETE",
        path: "/api/v1/links/box2/threads/team-sync",
        query: {},
        headers: {},
        caller: humanCaller("owner"),
      },
      routerDepsFor(desk),
    );
    expect(unshareRes.status).toBe(200);
  });

  it("routes name@node DMs bidirectionally (including remote agentId lookup) and fails closed with 503 when disconnected", async () => {
    const desk = await createBusNode("desk", "owner");
    const box2 = await createBusNode("box2", "operator");
    await seedLocalAgent(box2.db, { agentId: "a_box2_claude", name: "claude", harness: "claude" });
    await connectPair(desk, box2);

    await waitFor(async () => {
      const rows = await desk.db.execute("SELECT 1 FROM gateway_peer_remote_agents WHERE agent_id = 'a_box2_claude'");
      return rows.rows.length === 1;
    });

    // 1. Unknown peer node fails closed with 404.
    const unknownRes = await handle(
      {
        method: "POST",
        path: "/api/v1/messages",
        query: {},
        headers: {},
        caller: humanCaller("owner"),
        body: { to: { verb: "dm", name: "claude@unknown" }, body: "should fail" },
      },
      routerDepsFor(desk),
    );
    expect(unknownRes.status).toBe(404);

    // 2. Owner sends DM to `claude@box2` via REST -> delivered to `claude` on box2 as `owner@desk`.
    const dmOutRes = await handle(
      {
        method: "POST",
        path: "/api/v1/messages",
        query: {},
        headers: {},
        caller: humanCaller("owner"),
        body: { to: { verb: "dm", name: "claude@box2" }, body: "ping claude" },
      },
      routerDepsFor(desk),
    );
    expect(dmOutRes.status).toBe(201);
    expect(box2.receivedDms).toHaveLength(1);
    expect(box2.receivedDms[0]).toMatchObject({
      to: "claude",
      from: "owner@desk",
      body: "ping claude",
    });
    // Inbound cross-node DM MUST carry delegated non-admin identity — NEVER local-operator!
    expect(isLocalOperatorCaller(box2.receivedDms[0]?.caller)).toBe(false);
    expect(box2.receivedDms[0]?.caller?.tier).toBe(Tier.Agent);
    expect(box2.receivedDms[0]?.caller?.locality).toBe(Locality.Trusted);

    // 3. Claude on box2 replies via Gateway REST DM to `owner@desk` -> synchronous end-to-end
    //    delivery back to desk's local operator `owner`.
    const replyRes = await handle(
      {
        method: "POST",
        path: "/api/v1/messages",
        query: {},
        headers: {},
        caller: {
          id: "agent:a_box2_claude",
          name: "claude",
          agentId: "a_box2_claude",
          project: "default",
          kind: Kind.Agent,
          locality: Locality.Local,
          tier: Tier.Agent,
        },
        body: { to: { verb: "dm", name: "owner@desk" }, body: "pong owner" },
      },
      routerDepsFor(box2),
    );
    expect(replyRes.status).toBe(201);

    await waitFor(async () => {
      const page = await canonicalDmHistory(desk.db, "claude@box2", "owner", { limit: 20 });
      return page.rows.some((r) => r.body === "pong owner");
    });

    // Verify both qualified name AND home-minted `agentId` read the full 2-way DM history cleanly.
    const byName = await canonicalDmHistory(desk.db, "claude@box2", "owner", { limit: 20 });
    expect(byName.rows.map((r) => ({ from: r.from, body: r.body }))).toEqual([
      { from: "owner", body: "ping claude" },
      { from: "claude@box2", body: "pong owner" },
    ]);
    const byAgentId = await canonicalDmHistory(desk.db, "a_box2_claude", "owner", { limit: 20 });
    expect(byAgentId.rows).toHaveLength(2);

    // Verify no loop back to box2.
    await new Promise((resolve) => setTimeout(resolve, 120));
    expect(box2.receivedDms).toHaveLength(1); // 1 inbound from owner@desk (outbound went synchronously to desk)

    // 4. Disconnect peer link -> DM queues (T-1680 store-and-forward) while thread member add fails closed with 503.
    await box2.manager.stop();
    await box2.stopServer();
    await waitFor(() => !desk.manager.isPeerConnected("box2"));

    const downDmRes = await handle(
      {
        method: "POST",
        path: "/api/v1/messages",
        query: {},
        headers: {},
        caller: humanCaller("owner"),
        body: { to: { verb: "dm", name: "claude@box2" }, body: "while down" },
      },
      routerDepsFor(desk),
    );
    expect(downDmRes.status).toBe(201);
    expect(downDmRes.body).toMatchObject({
      queued: true,
      deliveryStatus: "waiting_for_peer",
    });

    await desk.commands.submit(
      COMMAND_KINDS.threadCreate,
      { name: "offline-check" },
      humanCaller("owner"),
    );
    const downMemberRes = await handle(
      {
        method: "POST",
        path: "/api/v1/threads/offline-check/members",
        query: {},
        headers: {},
        caller: humanCaller("owner"),
        body: { member: "claude@box2" },
      },
      routerDepsFor(desk),
    );
    expect(downMemberRes.status).toBe(503);
  });

  it("enforces owner-only link mode, rejects null-threadId shares, never falls back an exact agent DM to a human operator, and only compensates local membership changes it actually made", async () => {
    const desk = await createBusNode("desk", "owner");
    const box2 = await createBusNode("box2", "owner", { allowTalkMode: true });
    // Seed an agent on box2 whose display name matches the local operator name (`owner`) to prove
    // exact agent DM not-found NEVER falls into human/operator insertion!
    await seedLocalAgent(box2.db, { agentId: "a_owner_bot", name: "owner", harness: "claude" });
    await seedLocalAgent(box2.db, { agentId: "a_box2_claude", name: "claude", harness: "claude" });

    // 1. Bundled peer grants are retired; owner-only session policy remains separate.
    await expect(
      box2.manager.createInvite({
        node: "desk",
        mode: "talk",
        publicUrl: box2.url,
        grants: [{ subjectKind: "agent", subjectId: "a_box2_claude", capabilities: ["session.hitl"] }],
      }),
    ).rejects.toMatchObject({ code: "peer_grants_retired", status: 410 });

    await connectPair(desk, box2, "owner");

    // 2. Incomplete share row (`thread_id IS NULL`) MUST NOT act as consent (409 thread_identity_mismatch).
    await box2.commands.submit(COMMAND_KINDS.threadCreate, { name: "null-share" }, humanCaller("owner"));
    await box2.db.execute({
      sql: "INSERT INTO gateway_peer_shared_threads (thread_name, node_name, thread_id, created_at) VALUES ('null-share', 'desk', NULL, ?)",
      args: [Date.now()],
    });
    await expect(
      desk.manager.callRpc("box2", "bus.thread.deliver", {
        deliveryId: "null_share_post_1",
        originNode: "desk",
        via: ["desk"],
        thread: "null-share",
        from: "owner",
        body: "must reject incomplete share row",
      }),
    ).rejects.toMatchObject({ code: "thread_identity_mismatch", status: 409 });

    // 3. Exact agent DM whose authoritative submission throws 404 MUST return 404 and NEVER
    //    fall back into inserting a human/operator DM (even when agent display name == operator name!).
    const origSubmit = box2.commands.submit.bind(box2.commands);
    box2.commands.submit = async <T = unknown>(
      kind: string,
      req: unknown,
      caller?: GatewayCallerIdentity,
      opts?: { idempotencyKey?: string },
    ): Promise<T> => {
      if (kind === COMMAND_KINDS.messagePostSend) {
        throw new GatewayError(404, "agent runtime vanished before delivery");
      }
      return origSubmit<T>(kind, req, caller, opts);
    };
    await expect(
      desk.manager.callRpc("box2", "bus.dm.send", {
        deliveryId: "exact_agent_no_human_fallback",
        originNode: "desk",
        via: ["desk"],
        to: "owner",
        toAgentId: "a_owner_bot",
        from: "owner",
        body: "must not become human DM",
        createdAt: Date.now(),
      }),
    ).rejects.toMatchObject({ code: "dm_target_not_found", status: 404 });
    const box2Msgs = await box2.db.execute("SELECT 1 FROM gateway_peer_messages WHERE body = 'must not become human DM'");
    expect(box2Msgs.rows).toHaveLength(0);
    box2.commands.submit = origSubmit;

    // 4. Conditional compensation: if `claude@box2` was ALREADY in local `#preexisting`,
    //    a failed remote sync (e.g. colliding unshared `#preexisting` on box2) MUST NOT remove it locally!
    await desk.commands.submit(
      COMMAND_KINDS.threadCreate,
      { name: "preexisting", members: ["claude@box2"] },
      humanCaller("owner"),
    );
    await box2.commands.submit(COMMAND_KINDS.threadCreate, { name: "preexisting" }, humanCaller("owner"));
    const duplicateAdd = await handle(
      {
        method: "POST",
        path: "/api/v1/threads/preexisting/members",
        query: {},
        headers: {},
        caller: humanCaller("owner"),
        body: { member: "claude@box2" },
      },
      routerDepsFor(desk),
    );
    expect(duplicateAdd.status).toBe(409);
    // Pre-existing membership MUST remain intact (compensation only undoes changes made by this request).
    expect((await canonicalThreadMembers(desk.db, "preexisting"))?.members).toContain("claude@box2");
  });

  it("shares in-flight inbound delivery promises (propagating real failures, never fabricating pending success) and submits owner-mode thread mutations as delegated peer caller (never local admin)", async () => {
    const desk = await createBusNode("desk", "owner");
    const box2 = await createBusNode("box2", "operator");
    await seedLocalAgent(box2.db, { agentId: "a_box2_claude", name: "claude", harness: "claude" });
    await connectPair(desk, box2, "owner");

    // 1. Owner-mode remote thread member sync NEVER uses `local-operator` / `Tier.Admin` on box2!
    await desk.commands.submit(COMMAND_KINDS.threadCreate, { name: "delegated-ops" }, humanCaller("owner"));
    const addRes = await handle(
      {
        method: "POST",
        path: "/api/v1/threads/delegated-ops/members",
        query: {},
        headers: {},
        caller: humanCaller("owner"),
        body: { member: "claude@box2" },
      },
      routerDepsFor(desk),
    );
    expect(addRes.status).toBe(201);
    const box2ThreadOps = box2.threadCommandCallers.filter((c) => c.thread === "delegated-ops");
    expect(box2ThreadOps.length).toBeGreaterThanOrEqual(1);
    for (const op of box2ThreadOps) {
      expect(isLocalOperatorCaller(op.caller)).toBe(false);
      expect(op.caller?.tier).toBe(Tier.Agent);
      expect(op.caller?.locality).toBe(Locality.Trusted);
      expect(op.caller?.access).toBe("peer");
    }

    // 2. Concurrent in-flight duplicate deliveries await the exact same Promise:
    //    when the first fails, BOTH reject (never returning fabricated `{ ok: true, messageId: "pending" }`)!
    let releaseFirst!: () => void;
    let shouldFail = true;
    let submitCount = 0;
    const origSubmit = box2.commands.submit.bind(box2.commands);
    box2.commands.submit = async <T = unknown>(
      kind: string,
      req: unknown,
      caller?: GatewayCallerIdentity,
      opts?: { idempotencyKey?: string },
    ): Promise<T> => {
      if (kind === COMMAND_KINDS.messagePostSend) {
        submitCount += 1;
        await new Promise<void>((resolve) => {
          releaseFirst = resolve;
        });
        if (shouldFail) {
          throw new GatewayError(500, "simulated transient write failure");
        }
      }
      return origSubmit<T>(kind, req, caller, opts);
    };

    const payload = {
      deliveryId: "dup_flight_1",
      originNode: "desk",
      via: ["desk"],
      to: "claude",
      toAgentId: "a_box2_claude",
      from: "owner",
      body: "concurrent test",
      createdAt: Date.now(),
    };
    const p1 = desk.manager.callRpc("box2", "bus.dm.send", payload);
    const p2 = desk.manager.callRpc("box2", "bus.dm.send", payload);
    const uncertain = { code: "peer_delivery_uncertain", status: 504 };
    const failures = Promise.all([
      expect(p1).rejects.toMatchObject(uncertain),
      expect(p2).rejects.toMatchObject(uncertain),
    ]);
    await waitFor(() => submitCount === 1);
    releaseFirst();
    await failures;
    expect(submitCount).toBe(1);

    // Retry with same `deliveryId` once healthy succeeds with real durable messageId (and dedupes cleanly).
    shouldFail = false;
    const p3 = desk.manager.callRpc<{ ok: boolean; messageId: string }>("box2", "bus.dm.send", payload);
    const p4 = desk.manager.callRpc<{ ok: boolean; messageId: string }>("box2", "bus.dm.send", payload);
    await waitFor(() => submitCount === 2);
    releaseFirst();
    const [r3, r4] = await Promise.all([p3, p4]);
    expect(r3.ok).toBe(true);
    expect(r3.messageId).toMatch(/^m_box2_/);
    expect(r4.messageId).toBe(r3.messageId);
    expect(submitCount).toBe(2);
  });

  it("queues both DMs and shared-thread posts when the peer is unreachable", async () => {
    const desk = await createBusNode("desk", "owner");
    const box2 = await createBusNode("box2", "operator");
    await seedLocalAgent(box2.db, { agentId: "a_box2_claude", name: "claude", harness: "claude" });
    await connectPair(desk, box2, "owner");

    await desk.commands.submit(
      COMMAND_KINDS.threadCreate,
      { name: "ops-shared" },
      humanCaller("owner"),
    );
    const shareRes = await handle(
      {
        method: "POST",
        path: "/api/v1/links/box2/threads",
        query: {},
        headers: {},
        caller: humanCaller("owner"),
        body: { thread: "ops-shared" },
      },
      routerDepsFor(desk),
    );
    expect(shareRes.status).toBe(201);

    // Disconnect box2 -> both DMs and shared-thread posts queue durably for delivery on reconnect.
    await box2.manager.stop();
    await box2.stopServer();
    await waitFor(() => !desk.manager.isPeerConnected("box2"));

    const offlineDmRes = await handle(
      {
        method: "POST",
        path: "/api/v1/messages",
        query: {},
        headers: {},
        caller: humanCaller("owner"),
        body: { to: { verb: "dm", name: "claude@box2" }, body: "dm while offline" },
      },
      routerDepsFor(desk),
    );
    expect(offlineDmRes.status).toBe(201);
    expect(offlineDmRes.body).toMatchObject({
      queued: true,
      deliveryStatus: "waiting_for_peer",
    });

    const offlinePostRes = await handle(
      {
        method: "POST",
        path: "/api/v1/messages",
        query: {},
        headers: {},
        caller: humanCaller("owner"),
        body: { to: { verb: "post", thread: "ops-shared" }, body: "post while offline" },
      },
      routerDepsFor(desk),
    );
    expect(offlinePostRes.status).toBe(201);
    const deskHistory = await canonicalThreadHistory(desk.db, "ops-shared", { limit: 20 });
    expect(deskHistory.rows.map((r) => r.body)).toEqual(["post while offline"]);
    const pendingPost = await desk.db.execute(
      "SELECT peer_node, thread_name, remote_message_id FROM gateway_peer_thread_deliveries WHERE peer_node = 'box2' AND thread_name = 'ops-shared'",
    );
    expect(pendingPost.rows).toHaveLength(1);
    expect(pendingPost.rows[0]?.remote_message_id).toBeNull();
  });

  it("does not re-mirror an idempotent REST receipt to a freshly approved same-name thread", async () => {
    const desk = await createBusNode("desk", "owner");
    const box2 = await createBusNode("box2", "operator");
    await connectPair(desk, box2, "owner");
    const thread = "review-incarnation";
    await desk.commands.submit(COMMAND_KINDS.threadCreate, { name: thread }, humanCaller("owner"));
    await desk.bridge.shareThread("box2", thread, "owner");
    const request = {
      method: "POST" as const,
      path: "/api/v1/messages",
      query: {},
      headers: { "idempotency-key": "original-post" },
      caller: humanCaller("owner"),
      body: { to: { verb: "post", thread }, body: "belongs to the original thread only" },
    };
    const first = await handle(request, routerDepsFor(desk));
    expect(first.status).toBe(201);

    // Substitute the authoritative projections of two re-created, newly approved seats.
    // The local command worker still returns its previously committed idempotent receipt.
    for (const node of [desk, box2]) {
      const newId = `th_${node.name}_replacement`;
      await node.db.execute({
        sql: "UPDATE core_shared_threads_v1 SET thread_id = ? WHERE name = ?",
        args: [newId, thread],
      });
      await node.db.execute({
        sql: "UPDATE gateway_peer_shared_threads SET thread_id = ? WHERE thread_name = ?",
        args: [newId, thread],
      });
      node.threads.get(thread)!.threadId = newId;
    }
    const retry = await handle(request, routerDepsFor(desk));
    expect(retry.status).toBe(409);
    const after = await canonicalThreadHistory(box2.db, thread, { limit: 20 });
    expect(after.rows).toHaveLength(0);
  });

  it("does not re-mirror an original REST receipt after only the recipient replaces its thread and the origin restarts", async () => {
    const desk = await createBusNode("desk", "owner");
    const box2 = await createBusNode("box2", "operator");
    await connectPair(desk, box2, "owner");
    const thread = "remote-incarnation";
    await desk.commands.submit(COMMAND_KINDS.threadCreate, { name: thread }, humanCaller("owner"));
    await desk.bridge.shareThread("box2", thread, "owner");
    const request = {
      method: "POST" as const,
      path: "/api/v1/messages",
      query: {},
      headers: { "idempotency-key": "original-thread-receipt" },
      caller: humanCaller("owner"),
      body: { to: { verb: "post", thread }, body: "for the original remote thread only" },
    };
    expect((await handle(request, routerDepsFor(desk))).status).toBe(201);

    const replacement = "th_box2_replacement";
    await box2.db.execute({
      sql: "UPDATE core_shared_threads_v1 SET thread_id = ? WHERE name = ?",
      args: [replacement, thread],
    });
    box2.threads.get(thread)!.threadId = replacement;
    // Even if share metadata were manually tampered to point at the replacement, the persisted
    // delivery receipt and peerTargets on A still refuse re-mirroring after bridge restart.
    await desk.db.execute({
      sql: "UPDATE gateway_peer_shared_threads SET remote_thread_id = ? WHERE thread_name = ? AND node_name = 'box2'",
      args: [replacement, thread],
    });
    await box2.db.execute({
      sql: "UPDATE gateway_peer_shared_threads SET thread_id = ? WHERE thread_name = ? AND node_name = 'desk'",
      args: [replacement, thread],
    });
    expect((await canonicalThreadHistory(box2.db, thread, { limit: 20 })).rows).toHaveLength(0);

    // Same persisted routing/receipt data on A; only its in-memory bridge was replaced.
    const restarted = new PeerBusBridge({
      manager: desk.manager,
      db: () => desk.db,
      commands: desk.commands,
      changeBus: desk.bus,
    });
    const retryRes = await handle(request, { ...routerDepsFor(desk), peerBus: () => restarted });
    expect(retryRes.status).toBe(409);
    expect((await canonicalThreadHistory(box2.db, thread, { limit: 20 })).rows).toHaveLength(0);

    // A brand-new post admitted against the current active share mirrors cleanly after restart.
    const freshRes = await handle(
      {
        method: "POST",
        path: "/api/v1/messages",
        query: {},
        headers: { "idempotency-key": "fresh-post-after-restart" },
        caller: humanCaller("owner"),
        body: { to: { verb: "post", thread }, body: "new message for replacement thread" },
      },
      { ...routerDepsFor(desk), peerBus: () => restarted },
    );
    expect(freshRes.status).toBe(201);
    const box2AfterFresh = await canonicalThreadHistory(box2.db, thread, { limit: 20 });
    expect(box2AfterFresh.rows.map((r) => r.body)).toEqual(["new message for replacement thread"]);
  });

  it("does not mirror a committed local-only REST post when its projection runs after the first share", async () => {
    const desk = await createBusNode("desk", "owner");
    const box2 = await createBusNode("box2", "operator");
    await connectPair(desk, box2, "owner");
    const thread = "share-after-commit";
    await desk.commands.submit(COMMAND_KINDS.threadCreate, { name: thread }, humanCaller("owner"));
    let entered = false;
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const deliver = desk.bridge.onLocalMessageAccepted.bind(desk.bridge);
    desk.bridge.onLocalMessageAccepted = async (event) => {
      entered = true;
      await gate;
      await deliver(event);
    };
    const posting = handle(
      {
        method: "POST",
        path: "/api/v1/messages",
        query: {},
        headers: { "idempotency-key": "private-before-share" },
        caller: humanCaller("owner"),
        body: { to: { verb: "post", thread }, body: "local-only note" },
      },
      routerDepsFor(desk),
    );
    try {
      await waitFor(() => entered);
      await desk.bridge.shareThread("box2", thread, "owner");
    } finally {
      release();
    }
    const postRes = await posting;
    expect(postRes.status).toBe(201);
    expect((await canonicalThreadHistory(box2.db, thread, { limit: 20 })).rows).toHaveLength(0);

    // Retrying that same pre-share idempotency key after sharing MUST also refuse (409) with 0 remote rows.
    const retryRes = await handle(
      {
        method: "POST",
        path: "/api/v1/messages",
        query: {},
        headers: { "idempotency-key": "private-before-share" },
        caller: humanCaller("owner"),
        body: { to: { verb: "post", thread }, body: "local-only note" },
      },
      routerDepsFor(desk),
    );
    expect(retryRes.status).toBe(409);
    expect((await canonicalThreadHistory(box2.db, thread, { limit: 20 })).rows).toHaveLength(0);
  });

  it("does not acknowledge a one-sided explicit re-share while retaining its old local thread ID", async () => {
    const desk = await createBusNode("desk", "owner");
    const box2 = await createBusNode("box2", "operator");
    await connectPair(desk, box2, "owner");
    const thread = "replace-before-reshare";
    await desk.commands.submit(COMMAND_KINDS.threadCreate, { name: thread }, humanCaller("owner"));
    await desk.bridge.shareThread("box2", thread, "owner");
    const before = (await desk.bridge.listSharedThreads("box2")).threads[0]!;
    const replacement = "th_box2_new_local";
    // A normal thread replacement does not delete the separate peer-share row.
    await box2.db.execute({
      sql: "UPDATE core_shared_threads_v1 SET thread_id = ? WHERE name = ?",
      args: [replacement, thread],
    });
    box2.threads.get(thread)!.threadId = replacement;
    const res = await handle(
      {
        method: "POST",
        path: "/api/v1/links/desk/threads",
        query: {},
        headers: {},
        caller: humanCaller("operator"),
        body: { thread },
      },
      routerDepsFor(box2),
    );
    expect(res.status).toBe(409);
    expect(JSON.stringify(res.body)).toContain("share a new thread instead");
    expect(JSON.stringify(res.body)).not.toContain("unshare before sharing");
    expect((await desk.bridge.listSharedThreads("box2")).threads[0]?.remoteThreadId).toBe(
      before.remoteThreadId,
    );

    // Once unshared on a link, a thread can NEVER be re-shared under the same name from either side
    // (local revocation can never be undone by an inbound Share).
    const unshared = await handle(
      {
        method: "DELETE",
        path: `/api/v1/links/box2/threads/${thread}`,
        query: {},
        headers: {},
        caller: humanCaller("owner"),
      },
      routerDepsFor(desk),
    );
    expect(unshared.status).toBe(200);
    expect((await box2.bridge.listSharedThreads("desk")).threads).toHaveLength(0);
    expect((await desk.bridge.listSharedThreads("box2")).threads).toHaveLength(0);

    // Peer attempting to re-share the unshared name is refused 409 thread_unshared (cannot undo local Unshare).
    const peerReshare = await handle(
      {
        method: "POST",
        path: "/api/v1/links/desk/threads",
        query: {},
        headers: {},
        caller: humanCaller("operator"),
        body: { thread },
      },
      routerDepsFor(box2),
    );
    expect(peerReshare.status).toBe(409);
    expect(JSON.stringify(peerReshare.body)).toContain("thread_unshared");
    expect(JSON.stringify(peerReshare.body)).toContain("share a new thread instead");

    // Local side attempting to re-share the same unshared name is also refused 409 thread_unshared.
    const localReshare = await handle(
      {
        method: "POST",
        path: "/api/v1/links/box2/threads",
        query: {},
        headers: {},
        caller: humanCaller("owner"),
        body: { thread },
      },
      routerDepsFor(desk),
    );
    expect(localReshare.status).toBe(409);
    expect(JSON.stringify(localReshare.body)).toContain("thread_unshared");
    expect((await desk.bridge.listSharedThreads("box2")).threads).toHaveLength(0);

    // Sharing a brand-new thread works cleanly and mirrors proved REST posts.
    const freshThread = `${thread}-v2`;
    await box2.commands.submit(COMMAND_KINDS.threadCreate, { name: freshThread }, humanCaller("operator"));
    const shareFresh = await handle(
      {
        method: "POST",
        path: "/api/v1/links/desk/threads",
        query: {},
        headers: {},
        caller: humanCaller("operator"),
        body: { thread: freshThread },
      },
      routerDepsFor(box2),
    );
    expect(shareFresh.status).toBe(201);
    const postFresh = await handle(
      {
        method: "POST",
        path: "/api/v1/messages",
        query: {},
        headers: {},
        caller: humanCaller("operator"),
        body: { to: { verb: "post", thread: freshThread }, body: "clean new thread" },
      },
      routerDepsFor(box2),
    );
    expect(postFresh.status).toBe(201);
    expect((await canonicalThreadHistory(desk.db, freshThread, { limit: 20 })).rows.map((r) => r.body)).toEqual([
      "clean new thread",
    ]);

    // Privacy guard preserved: DELETE + POST can NEVER adopt a never-shared private local thread.
    const privateThread = "never-shared-private";
    await desk.commands.submit(
      COMMAND_KINDS.threadCreate,
      { name: privateThread },
      humanCaller("owner"),
    );
    await box2.commands.submit(
      COMMAND_KINDS.threadCreate,
      { name: privateThread },
      humanCaller("operator"),
    );
    await handle(
      {
        method: "DELETE",
        path: `/api/v1/links/desk/threads/${privateThread}`,
        query: {},
        headers: {},
        caller: humanCaller("operator"),
      },
      routerDepsFor(box2),
    );
    const collidePrivate = await handle(
      {
        method: "POST",
        path: "/api/v1/links/desk/threads",
        query: {},
        headers: {},
        caller: humanCaller("operator"),
        body: { thread: privateThread },
      },
      routerDepsFor(box2),
    );
    expect(collidePrivate.status).toBe(409);
  });

  it("refuses 409 share_revoked instead of 201 if a share is revoked after REST admission and before remote delivery", async () => {
    const desk = await createBusNode("desk", "owner");
    const box2 = await createBusNode("box2", "operator");
    await connectPair(desk, box2, "owner");
    const thread = "mid-flight-revoke";
    await desk.commands.submit(COMMAND_KINDS.threadCreate, { name: thread }, humanCaller("owner"));
    await desk.bridge.shareThread("box2", thread, "owner");

    const baseDeps = routerDepsFor(desk);
    let revokedDuringSend = false;
    const res = await handle(
      {
        method: "POST",
        path: "/api/v1/messages",
        query: {},
        headers: {},
        caller: humanCaller("owner"),
        body: { to: { verb: "post", thread }, body: "revoked mid-flight" },
      },
      {
        ...baseDeps,
        commands: {
          async submit<T>(kind: string, params: unknown, caller?: GatewayCallerIdentity, opts?: { idempotencyKey?: string }) {
            const ack = await desk.commands.submit<T>(kind, params, caller, opts);
            if (!revokedDuringSend && kind === COMMAND_KINDS.messagePostSend) {
              revokedDuringSend = true;
              await desk.bridge.unshareThread("box2", thread);
            }
            return ack;
          },
        },
      },
    );
    expect(res.status).toBe(409);
    expect((await canonicalThreadHistory(box2.db, thread, { limit: 20 })).rows).toHaveLength(0);
  });

  it("refuses a stale explicit remote agentId without falling back to qualified name, and enforces synchronous remote receipt on shared-thread REST posts while surfacing offline native mirror failures", async () => {
    const desk = await createBusNode("desk", "owner");
    const box2 = await createBusNode("box2", "operator");
    await seedLocalAgent(box2.db, { agentId: "a_box2_claude", name: "claude", harness: "claude" });
    await connectPair(desk, box2, "owner");

    await waitFor(async () => {
      const rows = await desk.db.execute("SELECT 1 FROM gateway_peer_remote_agents WHERE agent_id = 'a_box2_claude'");
      return rows.rows.length === 1;
    });

    // 1. Stale explicit remote agentId with a matching live qualified name MUST fail with 404
    //    and NEVER fall back to delivering to the same-name replacement (`a_box2_claude`).
    const staleRes = await handle(
      {
        method: "POST",
        path: "/api/v1/messages",
        query: {},
        headers: {},
        caller: humanCaller("owner"),
        body: {
          to: { verb: "dm", agentId: "a_box2_stale_deleted", name: "claude@box2" },
          body: "must not retarget to replacement",
        },
      },
      routerDepsFor(desk),
    );
    expect(staleRes.status).toBe(404);
    expect(box2.receivedDms).toHaveLength(0);

    // 2. Shared-thread REST post delivers synchronously to box2 before returning 201 (and does
    //    not double-deliver when the async projection event runs).
    await desk.commands.submit(
      COMMAND_KINDS.threadCreate,
      { name: "sync-thread" },
      humanCaller("owner"),
    );
    const shareRes = await handle(
      {
        method: "POST",
        path: "/api/v1/links/box2/threads",
        query: {},
        headers: {},
        caller: humanCaller("owner"),
        body: { thread: "sync-thread" },
      },
      routerDepsFor(desk),
    );
    expect(shareRes.status).toBe(201);

    const postRes = await handle(
      {
        method: "POST",
        path: "/api/v1/messages",
        query: {},
        headers: {},
        caller: humanCaller("owner"),
        body: { to: { verb: "post", thread: "sync-thread" }, body: "sync thread hello" },
      },
      routerDepsFor(desk),
    );
    expect(postRes.status).toBe(201);
    const box2History = await canonicalThreadHistory(box2.db, "sync-thread", { limit: 20 });
    expect(box2History.rows.map((r) => r.body)).toEqual(["sync thread hello"]);

    // 3. Unstamped native/MCP thread posts stay strictly local-only in MVP (never cross even
    //    when connected or after peer disconnect/reconnect).
    await desk.commands.submit(
      COMMAND_KINDS.messagePostSend,
      { to: { verb: "post", thread: "sync-thread" }, body: "unstamped native post stays local" },
      humanCaller("owner"),
    );
    await new Promise((resolve) => setTimeout(resolve, 80));
    const box2AfterNative = await canonicalThreadHistory(box2.db, "sync-thread", { limit: 20 });
    expect(box2AfterNative.rows.map((r) => r.body)).toEqual(["sync thread hello"]);

    await box2.manager.stop();
    await box2.stopServer();
    await waitFor(() => !desk.manager.isPeerConnected("box2"));

    const offlineRestRes = await handle(
      {
        method: "POST",
        path: "/api/v1/messages",
        query: {},
        headers: {},
        caller: humanCaller("owner"),
        body: { to: { verb: "post", thread: "sync-thread" }, body: "rest post while peer offline" },
      },
      routerDepsFor(desk),
    );
    expect(offlineRestRes.status).toBe(201);
    const pendingOffline = await desk.db.execute(
      "SELECT peer_node, thread_name, remote_message_id FROM gateway_peer_thread_deliveries WHERE peer_node = 'box2' AND thread_name = 'sync-thread' AND remote_message_id IS NULL",
    );
    expect(pendingOffline.rows).toHaveLength(1);
  });

  it("historical human/operator DM and daemon implicit replies stay bound to peer A across rename + retired-label reuse attempt with zero delivery to B", async () => {
    const hostNode = await createBusNode("owner", "Owner", { allowTalkMode: true });
    const milanA = await createBusNode("milan", "MilanOwnerA", { allowTalkMode: true });
    const milanB = await createBusNode("milan", "MilanOwnerB", { allowTalkMode: true });
    expect(milanA.manager.localNodeId).not.toBe(milanB.manager.localNodeId);

    await seedLocalAgent(hostNode.db, { agentId: "a_owner_alpha", name: "alpha" });

    // Connect peer A ("milan") as owner link to owner.
    await hostNode.manager.createInboundLink("milan", "nxlink_r1_peer_a_owner_123456", "owner");
    await milanA.manager.addOutboundLink(
      "owner",
      hostNode.url,
      "nxlink_r1_peer_a_owner_123456",
      "owner",
    );
    await waitFor(
      () => hostNode.manager.isPeerConnected("milan") && milanA.manager.isPeerConnected("owner"),
    );
    await hostNode.manager.syncLocalRosterNow(true);
    await milanA.manager.syncLocalRosterNow(true);

    // 1. Peer A's human operator (no agentId) sends a DM to owner's operator AND a DM to local agent `alpha`.
    const sendOpRes = await handle(
      {
        method: "POST",
        path: "/api/v1/messages",
        query: {},
        headers: {},
        caller: humanCaller("operator"),
        body: { to: { verb: "dm", name: "Owner@owner" }, body: "from-A-to-operator" },
      },
      routerDepsFor(milanA),
    );
    expect(sendOpRes.status).toBe(201);

    const sendAgRes = await handle(
      {
        method: "POST",
        path: "/api/v1/messages",
        query: {},
        headers: {},
        caller: humanCaller("operator"),
        body: { to: { verb: "dm", name: "alpha@owner" }, body: "from-A-to-alpha" },
      },
      routerDepsFor(milanA),
    );
    expect(sendAgRes.status).toBe(201);

    const parentHumanRow = (
      await hostNode.db.execute(
        "SELECT message_id, from_name, from_agent_id FROM gateway_peer_messages WHERE body = 'from-A-to-operator' LIMIT 1",
      )
    ).rows[0]!;
    const parentHumanMsgId = String(parentHumanRow.message_id);
    expect(parentHumanRow.from_name).toBe("operator@milan");
    expect(parentHumanRow.from_agent_id).toBeNull();

    const parentAgentRow = (
      await hostNode.db.execute(
        "SELECT message_id, from_name FROM gateway_peer_messages WHERE body = 'from-A-to-alpha' LIMIT 1",
      )
    ).rows[0]!;
    const parentAgentMsgId = String(parentAgentRow.message_id);
    expect(parentAgentRow.from_name).toBe("operator@milan");

    // 2. Rename peer A from "milan" -> "milan-laptop" on owner.
    const renameRes = await handle(
      {
        method: "POST",
        path: "/api/v1/links/milan/rename",
        query: {},
        headers: {},
        caller: humanCaller("Owner"),
        body: { label: "milan-laptop" },
      },
      routerDepsFor(hostNode),
    );
    expect(renameRes.status).toBe(200);

    // 3. Distinct peer B tries to claim retired label "milan":
    //    - Explicit add for "milan" fails closed 409 node_name_conflict.
    const explicitAddB = await handle(
      {
        method: "POST",
        path: "/api/v1/links",
        query: {},
        headers: {},
        caller: humanCaller("Owner"),
        body: {
          node: "milan",
          url: milanB.url,
          token: "nxlink_r1_peer_b_explicit_12345",
          mode: "owner",
        },
      },
      routerDepsFor(hostNode),
    );
    expect(explicitAddB.status).toBe(409);
    expect(explicitAddB.body).toMatchObject({ error: { code: "node_name_conflict" } });

    //    - Owner invite from peer B (wire name "milan") auto-disambiguates to "milan-2" (NEVER "milan").
    const invB = await milanB.manager.createInvite({
      node: "owner",
      mode: "owner",
      publicUrl: milanB.url,
    });
    const acceptedB = await hostNode.manager.acceptInvite({ inviteCode: invB.inviteCode });
    expect(acceptedB.link.node).toBe("milan-2");
    expect(acceptedB.link.wireNodeName).toBe("milan");
    await waitFor(
      () => hostNode.manager.isPeerConnected("milan-2") && milanB.manager.isPeerConnected("owner"),
    );

    // 4. Local operator explicitly replies to A's pre-rename human/no-agent-ID DM -> goes to A ("milan-laptop"), ZERO to B!
    const replyHumanRes = await handle(
      {
        method: "POST",
        path: "/api/v1/messages",
        query: {},
        headers: {},
        caller: humanCaller("Owner"),
        body: {
          to: { verb: "reply", messageId: parentHumanMsgId },
          body: "reply-to-A-human",
        },
      },
      routerDepsFor(hostNode),
    );
    expect(replyHumanRes.status).toBe(201);
    expect(
      (await milanA.db.execute("SELECT body FROM gateway_peer_messages WHERE body = 'reply-to-A-human'"))
        .rows,
    ).toHaveLength(1);
    expect(
      (await milanB.db.execute("SELECT body FROM gateway_peer_messages WHERE body = 'reply-to-A-human'"))
        .rows,
    ).toHaveLength(0);

    // 5. Local agent `alpha` sends implicit daemon reply (`to: { verb: "reply" }`) whose daemon
    //    `reply_contexts` still holds `from_name = "operator@milan"` -> goes to A, ZERO to B!
    const agentCaller: GatewayCallerIdentity = {
      id: "a_owner_alpha",
      agentId: "a_owner_alpha",
      name: "alpha",
      project: "default",
      kind: Kind.Agent,
      locality: Locality.Local,
      tier: Tier.Agent,
      sessionId: "s_a_owner_alpha",
      runtimeId: "rt_a_owner_alpha",
      credentialFacet: "local",
    };
    const implicitRes = await handle(
      {
        method: "POST",
        path: "/api/v1/messages",
        query: {},
        headers: {},
        caller: agentCaller,
        body: { to: { verb: "reply" }, body: "implicit-reply-to-A" },
      },
      {
        ...routerDepsFor(hostNode),
        resolveReplyTarget: async () => ({
          kind: "dm",
          toName: "operator@milan",
          messageId: parentAgentMsgId,
        }),
      },
    );
    expect(implicitRes.status).toBe(201);
    expect(
      (await milanA.db.execute("SELECT body FROM gateway_peer_messages WHERE body = 'implicit-reply-to-A'"))
        .rows,
    ).toHaveLength(1);
    expect(
      (await milanB.db.execute("SELECT body FROM gateway_peer_messages WHERE body = 'implicit-reply-to-A'"))
        .rows,
    ).toHaveLength(0);

    // 6. Implicit daemon reply even without projected `messageId` still fences via retired-label witness -> A, ZERO to B!
    const implicitNoIdRes = await handle(
      {
        method: "POST",
        path: "/api/v1/messages",
        query: {},
        headers: {},
        caller: agentCaller,
        body: { to: { verb: "reply" }, body: "implicit-no-id-to-A" },
      },
      {
        ...routerDepsFor(hostNode),
        resolveReplyTarget: async () => ({
          kind: "dm",
          toName: "operator@milan",
        }),
      },
    );
    expect(implicitNoIdRes.status).toBe(201);
    expect(
      (await milanA.db.execute("SELECT body FROM gateway_peer_messages WHERE body = 'implicit-no-id-to-A'"))
        .rows,
    ).toHaveLength(1);
    expect(
      (await milanB.db.execute("SELECT body FROM gateway_peer_messages WHERE body = 'implicit-no-id-to-A'"))
        .rows,
    ).toHaveLength(0);

    // 7. Even if a rogue/legacy row were manually forced under "milan" with a different link_id,
    //    immutable witness on `parentHumanMsgId` refuses 409 with zero delivery to B!
    await hostNode.manager.removeLink("milan-laptop");
    await hostNode.db.execute({
      sql: `INSERT INTO gateway_peer_links
            (node_name, link_id, wire_node_name, url, direction, mode, approval_state, owner_name,
             fingerprint, generation, token_hash, status, roster_synced, roster_revision,
             remote_node_id, created_at, updated_at)
            VALUES ('milan', 'lnk_rogue_b', 'milan', NULL, 'inbound', 'owner', 'approved', 'MilanOwnerB',
                    'fp_b', 1, '0000', 'connected', 1, 1, '44444444-4444-4444-8444-444444444444', 1, 1)`,
      args: [],
    });
    const refusedAfterDelete = await handle(
      {
        method: "POST",
        path: "/api/v1/messages",
        query: {},
        headers: {},
        caller: humanCaller("Owner"),
        body: {
          to: { verb: "reply", messageId: parentHumanMsgId },
          body: "must-not-reach-rogue-milan",
        },
      },
      routerDepsFor(hostNode),
    );
    expect(refusedAfterDelete.status).toBe(409);
    expect(refusedAfterDelete.body).toMatchObject({ error: { code: "dm_recipient_mismatch" } });
    expect(
      (await milanB.db.execute("SELECT body FROM gateway_peer_messages WHERE body = 'must-not-reach-rogue-milan'"))
        .rows,
    ).toHaveLength(0);
  });

  it("retried inbound DM (operator sink + agent DM) and shared-thread delivery after rename produce one effect and stable receipt across restart", async () => {
    const hostNode = await createBusNode("owner", "Owner");
    const milan = await createBusNode("milan", "MilanOwner");
    await seedLocalAgent(hostNode.db, { agentId: "a_owner_alpha", name: "alpha" });

    // Wrap owner.commands.submit to assert caller.principalId + idempotencyKey scoping matches gateway_ingress.
    const scopedIdempotency = new Map<string, string>();
    const recordedCalls: Array<{
      idempotencyKey?: string;
      principalId?: string;
      sessionId?: string;
    }> = [];
    const innerCommands = hostNode.commands;
    const scopedCommands: CommandIntentSender = {
      async submit<T = unknown>(
        kind: string,
        req: unknown,
        caller?: GatewayCallerIdentity,
        opts?: { idempotencyKey?: string },
      ): Promise<T> {
        const p = (req ?? {}) as { idempotencyKey?: string };
        const idemKey = opts?.idempotencyKey ?? p.idempotencyKey;
        recordedCalls.push({
          idempotencyKey: idemKey,
          principalId: caller?.principalId,
          sessionId: caller?.sessionId,
        });
        if (idemKey) {
          const scopeKey = `${kind}:${caller?.principalId ?? caller?.name ?? ""}:${idemKey}`;
          const existingId = scopedIdempotency.get(scopeKey);
          if (existingId) {
            return { messageId: existingId } as T;
          }
          const res = (await innerCommands.submit<T>(kind, req, caller, opts)) as {
            messageId?: string;
          };
          if (res?.messageId) {
            scopedIdempotency.set(scopeKey, res.messageId);
          }
          return res as T;
        }
        return innerCommands.submit<T>(kind, req, caller, opts);
      },
    };
    const initialBridge = new PeerBusBridge({
      manager: hostNode.manager,
      db: () => hostNode.db,
      commands: scopedCommands,
      changeBus: hostNode.bus,
      localOperatorName: () => hostNode.operatorName,
    });
    initialBridge.register();

    await hostNode.manager.createInboundLink("milan", "nxlink_r2_idempotent_rename_1234", "owner");
    await milan.manager.addOutboundLink(
      "owner",
      hostNode.url,
      "nxlink_r2_idempotent_rename_1234",
      "owner",
    );
    await waitFor(
      () => hostNode.manager.isPeerConnected("milan") && milan.manager.isPeerConnected("owner"),
    );
    await hostNode.manager.syncLocalRosterNow(true);
    await milan.manager.syncLocalRosterNow(true);

    // Share thread "ops" from owner -> milan.
    await hostNode.commands.submit(
      COMMAND_KINDS.threadCreate,
      { name: "ops" },
      humanCaller("Owner"),
    );
    const shareRes = await handle(
      {
        method: "POST",
        path: "/api/v1/links/milan/threads",
        query: {},
        headers: {},
        caller: humanCaller("Owner"),
        body: { thread: "ops" },
      },
      routerDepsFor(hostNode),
    );
    expect(shareRes.status).toBe(201);
    const opsShare = (
      await hostNode.db.execute(
        "SELECT thread_id, remote_thread_id FROM gateway_peer_shared_threads WHERE thread_name = 'ops' AND node_name = 'milan' LIMIT 1",
      )
    ).rows[0]!;

    // 1. Initial deliveries BEFORE rename (operator DM, agent DM, shared thread).
    const opPayload = {
      deliveryId: "d_op_retry_1",
      originNode: "milan",
      via: ["milan"],
      to: "Owner",
      targetKind: "operator",
      from: "operator@milan",
      fromKind: "human",
      body: "r2-op-msg",
      mention: [],
      createdAt: 1000,
    };
    const agPayload = {
      deliveryId: "d_ag_retry_1",
      originNode: "milan",
      via: ["milan"],
      to: "alpha",
      toAgentId: "a_owner_alpha",
      from: "operator@milan",
      fromKind: "human",
      body: "r2-ag-msg",
      mention: [],
      createdAt: 1001,
    };
    const thPayload = {
      deliveryId: "d_th_retry_1",
      originNode: "milan",
      via: ["milan"],
      thread: "ops",
      originThreadId: String(opsShare.remote_thread_id),
      expectedRemoteThreadId: String(opsShare.thread_id),
      from: "operator@milan",
      fromKind: "human",
      body: "r2-th-msg",
      mention: [],
    };

    const opAck1 = await milan.manager.callRpc<{ ok: boolean; messageId: string }>(
      "owner",
      PEER_BUS_RPC_METHODS.dmSend,
      opPayload,
    );
    const agAck1 = await milan.manager.callRpc<{ ok: boolean; messageId: string }>(
      "owner",
      PEER_BUS_RPC_METHODS.dmSend,
      agPayload,
    );
    const thAck1 = await milan.manager.callRpc<{ ok: boolean; messageId: string }>(
      "owner",
      PEER_BUS_RPC_METHODS.threadDeliver,
      thPayload,
    );

    expect(recordedCalls).toHaveLength(2);
    const firstAgCall = recordedCalls[0]!;
    const firstThCall = recordedCalls[1]!;

    // 2. Rename "milan" -> "milan-laptop" on owner, and simulate Gateway restart with a fresh
    //    PeerBusBridge (empty in-memory `seenInbound` cache).
    const renameRes = await handle(
      {
        method: "POST",
        path: "/api/v1/links/milan/rename",
        query: {},
        headers: {},
        caller: humanCaller("Owner"),
        body: { label: "milan-laptop" },
      },
      routerDepsFor(hostNode),
    );
    expect(renameRes.status).toBe(200);

    const bridgeAfterRestart = new PeerBusBridge({
      manager: hostNode.manager,
      db: () => hostNode.db,
      commands: scopedCommands,
      changeBus: hostNode.bus,
      localOperatorName: () => hostNode.operatorName,
    });
    bridgeAfterRestart.register();

    // 3. Retry the exact same authenticated wire frames / deliveryIds after rename.
    const opAck2 = await milan.manager.callRpc<{ ok: boolean; messageId: string }>(
      "owner",
      PEER_BUS_RPC_METHODS.dmSend,
      opPayload,
    );
    const agAck2 = await milan.manager.callRpc<{ ok: boolean; messageId: string }>(
      "owner",
      PEER_BUS_RPC_METHODS.dmSend,
      agPayload,
    );
    const thAck2 = await milan.manager.callRpc<{ ok: boolean; messageId: string }>(
      "owner",
      PEER_BUS_RPC_METHODS.threadDeliver,
      thPayload,
    );

    expect(opAck2.messageId).toBe(opAck1.messageId);
    expect(agAck2.messageId).toBe(agAck1.messageId);
    expect(thAck2.messageId).toBe(thAck1.messageId);

    // Caller principalId/sessionId + idempotencyKey sent to command ingress MUST stay identical across rename!
    expect(recordedCalls).toHaveLength(4);
    expect(recordedCalls[2]).toEqual(firstAgCall);
    expect(recordedCalls[3]).toEqual(firstThCall);

    // Exactly ONE canonical message row each in bus_messages!
    expect(
      (await hostNode.db.execute("SELECT message_id FROM gateway_peer_messages WHERE body = 'r2-op-msg'")).rows,
    ).toHaveLength(1);
    expect(
      (await hostNode.db.execute("SELECT message_id FROM gateway_peer_messages WHERE body = 'r2-ag-msg'")).rows,
    ).toHaveLength(1);
    expect(
      (await hostNode.db.execute("SELECT message_id FROM core_shared_thread_messages_v1 WHERE body = 'r2-th-msg'")).rows,
    ).toHaveLength(1);
  });

  it("post-bind bound.remoteMessageId preserves stored peerLinkGeneration and witness for failure-report replay", async () => {
    const hostNode = await createBusNode("owner", "Owner");
    const milan = await createBusNode("milan", "MilanOwner");
    await seedLocalAgent(hostNode.db, { agentId: "a_owner_alpha", name: "alpha" });
    await seedLocalAgent(milan.db, { agentId: "a_milan_bravo", name: "bravo" });

    await hostNode.manager.createInboundLink("milan", "nxlink_post_bind_prov_1234", "owner");
    await milan.manager.addOutboundLink("owner", hostNode.url, "nxlink_post_bind_prov_1234", "owner");
    await waitFor(
      () => hostNode.manager.isPeerConnected("milan") && milan.manager.isPeerConnected("owner"),
    );
    await hostNode.manager.syncLocalRosterNow(true);
    await milan.manager.syncLocalRosterNow(true);

    const link = (await getPeerLink(hostNode.db, "milan"))!;
    expect(link).toBeTruthy();
    expect(link.remoteNodeId).toBeTruthy();

    // Strict command-submit double matching nexus-store's matching_existing_command rule.
    const committedRequests = new Map<string, string>();
    const committedReceipts = new Map<string, { messageId: string }>();
    const strictCommands: CommandIntentSender = {
      async submit<T = unknown>(
        kind: string,
        req: unknown,
        caller?: GatewayCallerIdentity,
        opts?: { idempotencyKey?: string },
      ): Promise<T> {
        const key = opts?.idempotencyKey ?? "missing";
        const canonical = JSON.stringify({ kind, caller, req });
        const existingReq = committedRequests.get(key);
        if (existingReq !== undefined) {
          if (existingReq !== canonical) {
            throw new Error("idempotency key already belongs to a different command request");
          }
          return committedReceipts.get(key) as T;
        }
        committedRequests.set(key, canonical);
        const receipt = { messageId: `notif_${committedReceipts.size + 1}` };
        committedReceipts.set(key, receipt);
        return receipt as T;
      },
    };
    const reporter = new PeerDeliveryFailureReporter({
      db: () => hostNode.db,
      manager: hostNode.manager,
      commands: strictCommands,
      localOperatorName: () => hostNode.operatorName,
    });

    const agentCaller: GatewayCallerIdentity = {
      id: "a_owner_alpha",
      agentId: "a_owner_alpha",
      name: "alpha",
      project: "default",
      kind: Kind.Agent,
      locality: Locality.Local,
      tier: Tier.Agent,
      sessionId: "s_a_owner_alpha",
      runtimeId: "rt_a_owner_alpha",
      credentialFacet: "local",
    };
    const idemKey = "idem-post-bind-race-1";
    const deliveryId = `dm_${createHash("sha256")
      .update(`${hostNode.name}\0${agentCaller.agentId}\0${idemKey}`, "utf8")
      .digest("hex")
      .slice(0, 32)}`;
    const localMessageId = `peer_dm_out_${createHash("sha256")
      .update(`${hostNode.name}\0${deliveryId}`, "utf8")
      .digest("hex")
      .slice(0, 24)}`;

    // Seed initial uncertain-receipt binding (remote_message_id = NULL, zero bus_messages rows).
    await bindPeerDmDelivery(hostNode.db, {
      originNode: hostNode.name,
      deliveryId,
      callerKey: agentCaller.agentId!,
      peerNode: "milan",
      targetName: "bravo",
      targetAgentId: "a_milan_bravo",
      localMessageId,
      peerLinkId: link.linkId,
      peerNodeId: link.remoteNodeId,
      peerLinkGeneration: link.generation,
      senderAgentId: agentCaller.agentId,
      senderName: agentCaller.name,
      senderKind: Kind.Agent,
      senderLocality: Locality.Local,
      now: 100,
    });
    expect((await hostNode.db.execute("SELECT COUNT(*) AS n FROM gateway_peer_messages")).rows[0]!.n).toBe(0);

    // Hold DM retry right between getPeerDmDelivery (remoteMessageId = null) and bindPeerDmDelivery.
    const origExecute = hostNode.db.execute.bind(hostNode.db);
    let reachedBind!: () => void;
    const bindReached = new Promise<void>((resolve) => { reachedBind = resolve; });
    let releaseBind!: () => void;
    const bindGate = new Promise<void>((resolve) => { releaseBind = resolve; });
    let holdNextBind = true;
    const executeSpy = vi.spyOn(hostNode.db, "execute").mockImplementation(async (stmt: unknown) => {
      const sql = typeof stmt === "string" ? stmt : (stmt as { sql?: string })?.sql ?? "";
      if (holdNextBind && sql.includes("INSERT OR IGNORE INTO gateway_peer_dm_deliveries")) {
        holdNextBind = false;
        reachedBind();
        await bindGate;
      }
      return origExecute(stmt as Parameters<Client["execute"]>[0]);
    });

    const retryPromise = hostNode.bridge.trySendRemoteDm(
      {
        to: { verb: "dm", agentId: "a_milan_bravo", name: "bravo@milan" },
        body: "hello post-bind",
      },
      agentCaller,
      idemKey,
    );
    await bindReached;

    // While retry is held, failure report arrives and CAS-binds remote_message_id without creating bus_messages.
    const reportFields = {
      deliveryId,
      remoteMessageId: "m_milan_remote_1",
      failedRecipientAgentId: "a_milan_bravo",
      originGeneration: link.generation,
      attempt: 1,
      errorCode: "receiver_delivery_failed" as const,
    };
    const report = { ...reportFields, reportId: failureReportId(reportFields) };
    const ctx = { peerNode: "milan", linkMode: "owner" as const, linkGeneration: link.generation };
    const firstNotice = await reporter.receive(report, ctx);
    expect(firstNotice).toEqual({ ok: true, messageId: "notif_1" });
    expect((await hostNode.db.execute("SELECT COUNT(*) AS n FROM gateway_peer_messages")).rows[0]!.n).toBe(0);

    // Release held retry -> takes post-bind `if (bound.remoteMessageId)` branch and creates origin bus_messages row.
    releaseBind();
    const ack = await retryPromise;
    executeSpy.mockRestore();
    expect(ack).toEqual({ messageId: localMessageId });
    expect(milan.receivedDms).toHaveLength(0);

    const originRows = await hostNode.db.execute({
      sql: "SELECT provenance_json FROM gateway_peer_messages WHERE message_id = ?",
      args: [localMessageId],
    });
    expect(originRows.rows).toHaveLength(1);
    const provenance = JSON.parse(String(originRows.rows[0]!.provenance_json));
    expect(provenance.peer).toMatchObject({
      peerLinkId: link.linkId,
      peerNodeId: link.remoteNodeId,
      peerLinkGeneration: link.generation,
      deliveryId,
      remoteMessageId: "m_milan_remote_1",
    });

    // Replay failure report now that bus_messages exists -> succeeds cleanly with no 409 and no mismatch.
    const replayNotice = await reporter.receive(report, ctx);
    expect(replayNotice).toEqual(firstNotice);
    expect(committedReceipts.size).toBe(1);
  });

  it("post-bind bound.remoteMessageId uses stored witness from bound even if peerLink generation/nodeId changed concurrently", async () => {
    const hostNode = await createBusNode("owner", "Owner");
    const milan = await createBusNode("milan", "MilanOwner");
    await seedLocalAgent(hostNode.db, { agentId: "a_owner_alpha", name: "alpha" });
    await seedLocalAgent(milan.db, { agentId: "a_milan_bravo", name: "bravo" });

    await hostNode.manager.createInboundLink("milan", "nxlink_post_bind_wit_1234", "owner");
    await milan.manager.addOutboundLink("owner", hostNode.url, "nxlink_post_bind_wit_1234", "owner");
    await waitFor(
      () => hostNode.manager.isPeerConnected("milan") && milan.manager.isPeerConnected("owner"),
    );
    await hostNode.manager.syncLocalRosterNow(true);
    await milan.manager.syncLocalRosterNow(true);

    const link = (await getPeerLink(hostNode.db, "milan"))!;
    const agentCaller: GatewayCallerIdentity = {
      id: "a_owner_alpha",
      agentId: "a_owner_alpha",
      name: "alpha",
      project: "default",
      kind: Kind.Agent,
      locality: Locality.Local,
      tier: Tier.Agent,
      sessionId: "s_a_owner_alpha",
      runtimeId: "rt_a_owner_alpha",
      credentialFacet: "local",
    };
    const idemKey = "idem-post-bind-witness-2";
    const deliveryId = `dm_${createHash("sha256")
      .update(`${hostNode.name}\0${agentCaller.agentId}\0${idemKey}`, "utf8")
      .digest("hex")
      .slice(0, 32)}`;
    const localMessageId = `peer_dm_out_${createHash("sha256")
      .update(`${hostNode.name}\0${deliveryId}`, "utf8")
      .digest("hex")
      .slice(0, 24)}`;

    await bindPeerDmDelivery(hostNode.db, {
      originNode: hostNode.name,
      deliveryId,
      callerKey: agentCaller.agentId!,
      peerNode: "milan",
      targetName: "bravo",
      targetAgentId: "a_milan_bravo",
      localMessageId,
      peerLinkId: link.linkId,
      peerNodeId: link.remoteNodeId,
      peerLinkGeneration: 1,
      senderAgentId: agentCaller.agentId,
      senderName: agentCaller.name,
      senderKind: Kind.Agent,
      senderLocality: Locality.Local,
      now: 100,
    });

    // Hold right before getPeerLink in trySendRemoteDm (after getPeerDmDelivery returned remoteMessageId = null).
    const origExecute = hostNode.db.execute.bind(hostNode.db);
    let reachedLinkLookup!: () => void;
    const linkLookupReached = new Promise<void>((resolve) => { reachedLinkLookup = resolve; });
    let releaseLinkLookup!: () => void;
    const linkLookupGate = new Promise<void>((resolve) => { releaseLinkLookup = resolve; });
    let sawInitialDeliveryLookup = false;
    let holdNextLinkLookup = true;
    const executeSpy = vi.spyOn(hostNode.db, "execute").mockImplementation(async (stmt: unknown) => {
      const sql = typeof stmt === "string" ? stmt : (stmt as { sql?: string })?.sql ?? "";
      if (sql.includes("FROM gateway_peer_dm_deliveries")) {
        sawInitialDeliveryLookup = true;
      } else if (
        sawInitialDeliveryLookup &&
        holdNextLinkLookup &&
        sql.includes("FROM gateway_peer_links l") &&
        sql.includes("WHERE l.node_name = ?")
      ) {
        holdNextLinkLookup = false;
        reachedLinkLookup();
        await linkLookupGate;
      }
      return origExecute(stmt as Parameters<Client["execute"]>[0]);
    });

    const retryPromise = hostNode.bridge.trySendRemoteDm(
      {
        to: { verb: "dm", agentId: "a_milan_bravo", name: "bravo@milan" },
        body: "hello concurrent witness",
      },
      agentCaller,
      idemKey,
    );
    await linkLookupReached;

    // Bind remote_message_id (as failure reporter CAS does) and concurrently mutate peer_links generation & remote_node_id.
    await origExecute({
      sql: "UPDATE gateway_peer_dm_deliveries SET remote_message_id = 'm_milan_remote_2' WHERE origin_node = ? AND delivery_id = ?",
      args: [hostNode.name, deliveryId],
    });
    await origExecute({
      sql: "UPDATE gateway_peer_links SET generation = 2, remote_node_id = '99999999-9999-4999-8999-999999999999' WHERE node_name = 'milan'",
      args: [],
    });

    releaseLinkLookup();
    const ack = await retryPromise;
    executeSpy.mockRestore();
    expect(ack).toEqual({ messageId: localMessageId });

    const originRows = await hostNode.db.execute({
      sql: "SELECT provenance_json FROM gateway_peer_messages WHERE message_id = ?",
      args: [localMessageId],
    });
    const provenance = JSON.parse(String(originRows.rows[0]!.provenance_json));
    expect(provenance.peer).toMatchObject({
      peerLinkId: link.linkId,
      peerNodeId: link.remoteNodeId,
      peerLinkGeneration: 1,
      deliveryId,
      remoteMessageId: "m_milan_remote_2",
    });
  });

  it("RED-3: waits for peer reconnect on explicit same-idempotencyKey retry of an unacknowledged DM and delivers with zero duplicates", async () => {
    const desk = await createBusNode("desk", "owner");
    const box2 = await createBusNode("box2", "operator");
    await seedLocalAgent(box2.db, { agentId: "a_box2_claude", name: "claude", harness: "claude" });
    await connectPair(desk, box2);

    await waitFor(async () => {
      const rows = await desk.db.execute("SELECT 1 FROM gateway_peer_remote_agents WHERE agent_id = 'a_box2_claude'");
      return rows.rows.length === 1;
    });

    const link = (await getPeerLink(desk.db, "box2"))!;
    expect(link).toBeTruthy();

    const caller = humanCaller("owner");
    const callerKey = caller.sessionId!;
    const idemKey = "retry-while-reconnecting-1";
    const deliveryId = `dm_${createHash("sha256")
      .update(`${desk.name}\0${callerKey}\0${idemKey}`, "utf8")
      .digest("hex")
      .slice(0, 32)}`;
    const localMessageId = `peer_dm_out_${createHash("sha256")
      .update(`${desk.name}\0${deliveryId}`, "utf8")
      .digest("hex")
      .slice(0, 24)}`;

    await bindPeerDmDelivery(desk.db, {
      originNode: desk.name,
      deliveryId,
      callerKey,
      peerNode: "box2",
      targetName: "claude",
      targetAgentId: "a_box2_claude",
      localMessageId,
      peerLinkId: link.linkId,
      peerNodeId: link.remoteNodeId,
      peerLinkGeneration: link.generation,
      senderName: caller.name,
      senderKind: Kind.Human,
      senderLocality: Locality.Local,
      now: Date.now(),
    });

    // Drop the active socket so desk is momentarily !isPeerConnected while auto-reconnecting.
    const activeConn = (desk.manager as unknown as {
      active: Map<string, { ws: { terminate: () => void } }>;
    }).active.get("box2")!;
    expect(activeConn).toBeTruthy();
    activeConn.ws.terminate();
    await waitFor(() => !desk.manager.isPeerConnected("box2"));

    const retryReq = {
      method: "POST" as const,
      path: "/api/v1/messages",
      query: {},
      headers: { "idempotency-key": idemKey },
      caller,
      body: { to: { verb: "dm", name: "claude@box2" }, body: "retry during reconnect" },
    };
    const retryRes = await handle(retryReq, routerDepsFor(desk));
    expect(retryRes.status).toBe(201);
    expect(box2.receivedDms).toHaveLength(1);
    expect(box2.receivedDms[0]).toMatchObject({
      to: "claude",
      from: "owner@desk",
      body: "retry during reconnect",
    });

    const row = await desk.db.execute({
      sql: "SELECT remote_message_id FROM gateway_peer_dm_deliveries WHERE origin_node = ? AND delivery_id = ?",
      args: [desk.name, deliveryId],
    });
    expect(row.rows[0]?.remote_message_id).toBeTruthy();

    // Replaying the same idempotency key again must stay idempotent with zero duplicates.
    const replayRes = await handle(retryReq, routerDepsFor(desk));
    expect(replayRes.status).toBe(201);
    expect(replayRes.body).toEqual(retryRes.body);
    expect(box2.receivedDms).toHaveLength(1);
  });

  it("shareThread falls back to daemon lookup when gateway.db threads projection misses, and accepts thread_id", async () => {
    const desk = await createBusNode("desk", "owner");
    const box2 = await createBusNode("box2", "milan");
    await connectPair(desk, box2, "owner");

    // Thread exists in the daemon store (e.g. created while Gateway was down, then daemon
    // restarted cleanly without a declared overflow gap) but is absent from desk's gateway.db.
    const daemonThreads = [
      { threadId: "t_348b6b18000040008000000000000001", name: "beacon-milan", createdAt: 1_700_000_000_000 },
      { threadId: "t_348b6b18000040008000000000000002", name: "by-id-only", createdAt: 1_700_000_000_001 },
    ];
    const lookupDaemonThread = vi.fn(async (nameOrId: string) =>
      daemonThreads.find((t) => t.name === nameOrId || t.threadId === nameOrId),
    );
    const bridge = new PeerBusBridge({
      manager: desk.manager,
      db: () => desk.db,
      commands: desk.commands,
      changeBus: desk.bus,
      localOperatorName: () => desk.operatorName,
      lookupDaemonThread,
    } as unknown as ConstructorParameters<typeof PeerBusBridge>[0]);
    bridge.register();

    // 1. Share by name when gateway.db has no row: resolves via daemon, backfills gateway.db, succeeds.
    const byName = await bridge.shareThread("box2", "beacon-milan", "owner");
    expect(byName).toMatchObject({
      ok: true,
      node: "box2",
      thread: "beacon-milan",
      threadId: "t_348b6b18000040008000000000000001",
      shared: true,
    });
    expect(lookupDaemonThread).toHaveBeenCalledWith("beacon-milan");
    const sharedRow = await desk.db.execute({
      sql: "SELECT thread_name, node_name, thread_id FROM gateway_peer_shared_threads WHERE thread_id = ?",
      args: ["t_348b6b18000040008000000000000001"],
    });
    expect(sharedRow.rows).toHaveLength(1);
    expect(sharedRow.rows[0]).toMatchObject({
      thread_name: "beacon-milan",
      node_name: "box2",
      thread_id: "t_348b6b18000040008000000000000001",
    });

    // 2. Share by t_... thread_id: resolves canonical name and immutable threadId, succeeds.
    const byId = await bridge.shareThread("box2", "t_348b6b18000040008000000000000002", "owner");
    expect(byId).toMatchObject({
      ok: true,
      node: "box2",
      thread: "by-id-only",
      threadId: "t_348b6b18000040008000000000000002",
      shared: true,
    });

    // 3. Control: genuinely missing thread still returns 404 local thread not found.
    await expect(bridge.shareThread("box2", "does-not-exist", "owner")).rejects.toMatchObject({
      code: "not_found",
      status: 404,
    });
  });
});

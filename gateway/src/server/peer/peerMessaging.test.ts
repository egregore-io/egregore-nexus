// @vitest-environment node
import { createServer } from "node:http";
import { applyGatewayDurableTestSchema } from "@server/store/tests/durableTestSchema";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import type { AddressInfo } from "node:net";
import type { Client } from "@libsql/client";
import { afterEach, describe, expect, it, vi } from "vitest";
import { GatewayError, type CommandIntentSender, type GatewayCallerIdentity } from "@server/api/http";
import { handle } from "@server/api/router";
import { COMMAND_KINDS } from "@server/command/ingress";
import { applyCanonicalProjection, type CanonicalProjectionEvent } from "@server/projection/apply";
import { GatewayChangeBus } from "@server/store/changeBus";
import { createGatewayStore } from "@server/store/client";
import { Kind, Locality, Tier, type SendRequest } from "@shared/types";
import { PEER_BUS_RPC_METHODS, PeerBusBridge } from "./busBridge";
import { PeerLinkError, PeerLinkManager } from "./manager";
import { PEER_WS_PATH, type PeerLinkMode } from "./protocol";
import { getPeerLink, getPeerSharedThread } from "./store";

const cleanup: Array<() => Promise<void>> = [];

afterEach(async () => {
  while (cleanup.length) await cleanup.pop()!();
});

function caller(name: string, agentId?: string): GatewayCallerIdentity {
  return { id: agentId ?? `human:${name}`, name, project: "default", agentId,
    kind: agentId ? Kind.Agent : Kind.Human, locality: Locality.Local, tier: Tier.Agent };
}

async function waitFor(predicate: () => boolean | Promise<boolean>): Promise<void> {
  const deadline = Date.now() + 4000;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise(resolve => setTimeout(resolve, 20));
  }
  throw new Error("Peer fixture did not connect");
}

async function seedAgent(db: Client, agentId: string, name: string): Promise<void> {
  const now = Date.now();
  await db.execute({
    sql: `INSERT OR REPLACE INTO identities_directory_v1
          (agent_id, name, tier, status, active_session_id, updated_at)
          VALUES (?, ?, 'agent', 'online', NULL, ?)`,
    args: [agentId, name, now],
  });
  await db.execute({
    sql: `INSERT OR REPLACE INTO identities_metadata_v1
          (agent_id, metadata_json, revision, updated_at)
          VALUES (?, ?, 1, ?)`,
    args: [agentId, JSON.stringify({ kind: "local.agent", owner: "owner", role: "agent" }), now],
  });
}

async function node(name: string) {
  const directory = await mkdtemp(join(tmpdir(), `nexus-t994-${name}-`));
  const db = await createGatewayStore({ url: pathToFileURL(join(directory, "peer.sqlite")).href });
  await applyGatewayDurableTestSchema(db);
  const bus = new GatewayChangeBus();
  const received: Array<{ request: SendRequest & { expectedThreadId?: string }; caller?: GatewayCallerIdentity }> = [];
  const threads = new Map<string, string>();
  const memberAdds: Array<Record<string, unknown>> = [];
  const idempotency = new Map<string, string>();
  let seq = 0;
  let messageSeq = 0;
  const project = async (kind: CanonicalProjectionEvent["kind"], payload: Record<string, unknown>) => {
    seq++;
    await applyCanonicalProjection(db, { version: 1, daemonEpoch: `epoch_${name}`, seq,
      eventId: `event_${name}_${seq}`, occurredAt: Date.now(), kind, payload });
  };
  const commands: CommandIntentSender = {
    async submit<T>(kind: string, raw: unknown, sender?: GatewayCallerIdentity, options?: { idempotencyKey?: string }): Promise<T> {
      if (kind === COMMAND_KINDS.threadCreate) {
        const thread = String((raw as { name: string }).name);
        if (threads.has(thread)) throw new GatewayError(409, "thread already exists");
        const threadId = `thread_${name}_${thread}`;
        threads.set(thread, threadId);
        const now = Date.now();
        await db.execute({
          sql: `INSERT OR REPLACE INTO core_shared_threads_v1
                (thread_id, name, project, archived_at, created_at, updated_at)
                VALUES (?, ?, 'default', NULL, ?, ?)`,
          args: [threadId, thread, now, now],
        });
        await project("thread.declared", { threadId, name: thread, createdAt: now });
        return null as T;
      }
      if (kind === COMMAND_KINDS.threadAddMember) {
        memberAdds.push(raw as Record<string, unknown>);
        return null as T;
      }
      if (kind !== COMMAND_KINDS.messagePostSend) throw new Error(`Unexpected test command: ${kind}`);
      const request = raw as SendRequest & { expectedThreadId?: string };
      const key = options?.idempotencyKey;
      if (key && idempotency.has(key)) return { messageId: idempotency.get(key)! } as T;
      if (request.to.verb === "dm" && request.to.agentId) {
        const rows = await db.execute({ sql: "SELECT agent_id FROM identities_directory_v1 WHERE agent_id=?", args: [request.to.agentId] });
        if (!rows.rows.length) throw new GatewayError(404, "exact agent no longer exists");
      }
      const threadId = request.to.verb === "post" ? threads.get(request.to.thread) : undefined;
      if (request.expectedThreadId && threadId !== request.expectedThreadId) throw new GatewayError(409, "thread identity changed");
      const messageId = `message_${name}_${++messageSeq}`;
      await project("message.accepted", {
        messageId, scope: request.to.verb === "dm" ? "dm" : "thread", threadId,
        fromName: sender?.name ?? "unknown", fromAgentId: sender?.agentId,
        toName: request.to.verb === "dm" ? request.to.name : request.to.verb === "post" ? request.to.thread : undefined,
        toAgentId: request.to.verb === "dm" ? request.to.agentId : undefined,
        body: request.body, mention: [], metadata: request.metadata ?? {},
        provenance: { from: sender?.name ?? "unknown", kind: sender?.kind ?? Kind.Agent,
          locality: sender?.locality ?? Locality.Trusted }, createdAt: Date.now(),
      });
      received.push({ request, caller: sender });
      if (key) idempotency.set(key, messageId);
      return { messageId } as T;
    },
  };
  const manager = new PeerLinkManager({ db: () => db, localNodeName: name, nexusHome: directory,
    localOwnerName: () => "owner", machineIdReader: () => `machine-${directory}`, allowTalkMode: true,
    changeBus: bus, reconnectInitialMs: 50, reconnectMaxMs: 100, pingIntervalMs: 5000, rosterDebounceMs: 15 });
  const bridge = new PeerBusBridge({ manager, db: () => db, commands, changeBus: bus, localOperatorName: () => "owner" });
  bridge.register();
  await manager.start();
  const server = createServer((_request, response) => { response.statusCode = 404; response.end(); });
  server.on("upgrade", (request, socket, head) => {
    if (new URL(request.url ?? "/", "http://127.0.0.1").pathname === PEER_WS_PATH) {
      void manager.handleUpgrade(request, socket, head);
    } else socket.destroy();
  });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  cleanup.push(async () => {
    await manager.stop();
    await new Promise<void>(resolve => server.close(() => resolve()));
    db.close();
    await rm(directory, { recursive: true, force: true });
  });
  return { name, db, manager, bridge, commands, received, threads, memberAdds, url: `http://127.0.0.1:${(server.address() as AddressInfo).port}` };
}

type Node = Awaited<ReturnType<typeof node>>;

async function connect(desk: Node, box: Node, mode: PeerLinkMode = "talk"): Promise<void> {
  const inbound = await box.manager.createInboundLink(desk.name, undefined, mode);
  await desk.manager.addOutboundLink(box.name, box.url, inbound.token, mode);
  await waitFor(() => desk.manager.isPeerConnected(box.name) && box.manager.isPeerConnected(desk.name));
  await desk.manager.syncLocalRosterNow(true);
  await box.manager.syncLocalRosterNow(true);
  // A retired grants table must not be consulted for messaging or thread sharing.
  await desk.db.execute("DROP TABLE IF EXISTS gateway_peer_grants");
  await box.db.execute("DROP TABLE IF EXISTS gateway_peer_grants");
}

describe("linked-node messaging without peer grants", () => {
  it("delivers unprojected name DMs and exact-ID DMs on a talk link without elevating the sender", async () => {
    const desk = await node("desk");
    const box = await node("box");
    await seedAgent(box.db, "agent_box_claude", "claude");
    await connect(desk, box);
    await desk.db.execute("DELETE FROM gateway_peer_remote_agents");
    const ack = await desk.bridge.trySendRemoteDm({ to: { verb: "dm", name: "claude@box" }, body: "hello by name" }, caller("timber", "agent_desk_timber"));
    expect(ack?.messageId).toBeTruthy();
    expect(box.received[0]).toMatchObject({ request: { to: { agentId: "agent_box_claude" }, body: "hello by name" },
      caller: { name: "timber@desk", kind: Kind.Agent, locality: Locality.Trusted, tier: Tier.Agent } });
    const frame = { deliveryId: "direct-exact", originNode: "desk", via: ["desk"],
      to: "claude", toAgentId: "agent_box_claude", from: "timber", body: "hello by id" };
    const first = await desk.manager.callRpc("box", PEER_BUS_RPC_METHODS.dmSend, frame);
    expect(await desk.manager.callRpc("box", PEER_BUS_RPC_METHODS.dmSend, frame)).toMatchObject(first as object);
    expect(box.received.filter(entry => entry.request.body === "hello by id")).toHaveLength(1);
  });

  it("replies to an unprojected sender using the original link and exact ID without retargeting a replacement", async () => {
    const desk = await node("desk");
    const box = await node("box");
    await seedAgent(desk.db, "agent_original_timber", "timber");
    await connect(desk, box);
    await box.db.execute("DELETE FROM gateway_peer_remote_agents");
    const link = (await getPeerLink(box.db, "desk"))!;
    const reply: SendRequest = { to: { verb: "dm", name: "timber@desk", agentId: "agent_original_timber" }, body: "reply" };
    const options = { peerWitness: { linkId: link.linkId, nodeId: link.remoteNodeId } };
    expect(await box.bridge.trySendRemoteDm(reply, caller("claude", "agent_box_claude"), "reply-1", options)).toHaveProperty("messageId");
    expect(desk.received[0]?.request.to).toMatchObject({ agentId: "agent_original_timber", name: "timber" });
    await desk.db.execute("DELETE FROM identities_directory_v1 WHERE agent_id='agent_original_timber'");
    await seedAgent(desk.db, "agent_replacement_timber", "timber");
    await expect(box.bridge.trySendRemoteDm(reply, caller("claude", "agent_box_claude"), "reply-2", options))
      .rejects.toMatchObject({ code: "dm_target_not_found" });
    expect(desk.received).toHaveLength(1);
    await expect(box.bridge.trySendRemoteDm(reply, caller("claude"), "reply-3", {
      peerWitness: { linkId: "missing-original-link", nodeId: link.remoteNodeId },
    })).rejects.toMatchObject({ code: "dm_recipient_mismatch" });
  });

  it("routes a real original-human DM and the agent's canonical-parent reply back to that human on a talk link", async () => {
    const desk = await node("desk");
    const box = await node("box");
    await seedAgent(box.db, "agent_box_claude", "claude");
    await connect(desk, box);
    const deps = (lane: Node) => ({ db: async () => { throw new Error("legacy read DB must not be queried"); }, canonicalDb: async () => lane.db,
      commands: lane.commands, peerLinks: () => lane.manager, peerBus: () => lane.bridge });
    const sent = await handle({ method: "POST", path: "/api/v1/messages", query: {}, headers: {},
      caller: caller("owner"), body: { to: { verb: "dm", name: "claude@box" }, body: "original human message" },
    }, deps(desk));
    expect(sent.status).toBe(201);
    const parent = (await box.db.execute("SELECT message_id,from_name,from_agent_id FROM gateway_peer_messages WHERE body='original human message'")).rows[0]!;
    expect(parent.from_name).toBe("owner@desk");
    expect(parent.from_agent_id).toBeNull();
    const request = { method: "POST", path: "/api/v1/messages", query: {},
      headers: { "idempotency-key": "original-human-reply" }, caller: caller("claude", "agent_box_claude"),
      body: { to: { verb: "reply", messageId: String(parent.message_id) }, body: "reply to original human" } };
    const reply = await handle(request, deps(box));
    expect(reply.status).toBe(201);
    expect(await handle(request, deps(box))).toEqual(reply);
    const arrived = (await desk.db.execute("SELECT from_name,from_agent_id,to_name,to_agent_id FROM gateway_peer_messages WHERE body='reply to original human'")).rows;
    expect(arrived).toHaveLength(1);
    expect(arrived[0]).toMatchObject({ from_name: "claude@box", from_agent_id: "agent_box_claude",
      to_name: "owner", to_agent_id: null });
    expect(desk.received).toHaveLength(0); // Human mail never enters the agent-command sink.
    const outsider = await handle({ ...request, headers: { "idempotency-key": "foreign-reply" },
      caller: caller("outsider", "agent_other") }, deps(box));
    expect(outsider.status).toBe(403);
  });

  it("shares talk threads and carries immutable thread IDs through delivery, reconnect sync, and unshare", async () => {
    const desk = await node("desk");
    const box = await node("box");
    await connect(desk, box);
    // Box is the host/inbound side of this talk link.
    await box.commands.submit(COMMAND_KINDS.threadCreate, { name: "work" }, caller("owner"));
    await box.bridge.shareThread("desk", "work");
    const originThreadId = box.threads.get("work")!;
    const remoteThreadId = desk.threads.get("work")!;
    expect(await box.bridge.assertSharedThreadReachable("work")).toEqual({ localThreadId: originThreadId, peers: { desk: remoteThreadId } });
    const frame = { deliveryId: "thread-1", originNode: "box", via: ["box"], thread: "work",
      originThreadId, expectedRemoteThreadId: remoteThreadId, from: "claude", body: "shared message" };
    await box.manager.callRpc("desk", PEER_BUS_RPC_METHODS.threadDeliver, frame);
    await box.manager.callRpc("desk", PEER_BUS_RPC_METHODS.threadDeliver, frame);
    expect(desk.received).toHaveLength(1);
    expect(desk.received[0]?.request.expectedThreadId).toBe(remoteThreadId);
    await box.bridge.syncSharedThreadsForPeer("desk");
    expect(await getPeerSharedThread(desk.db, "work", "box")).toMatchObject({ threadId: remoteThreadId, remoteThreadId: originThreadId });
    await expect(box.manager.callRpc("desk", PEER_BUS_RPC_METHODS.threadDeliver, {
      ...frame, deliveryId: "stale-thread", originThreadId: "replacement-thread",
    })).rejects.toMatchObject({ code: "thread_identity_mismatch" });
    await box.bridge.unshareThread("desk", "work");
    expect(await getPeerSharedThread(desk.db, "work", "box")).toBeUndefined();
    await expect(box.bridge.shareThread("desk", "work")).rejects.toMatchObject({ code: "thread_unshared" });
  });

  it("preserves disjoint operator targets, owner-only membership, origin checks, loops, and generation fences", async () => {
    const desk = await node("desk");
    const box = await node("box");
    await seedAgent(box.db, "agent_box_claude", "claude");
    await connect(desk, box);
    const frame = { deliveryId: "controls", originNode: "desk", via: ["desk"], from: "timber", body: "control" };
    await expect(desk.manager.callRpc("box", PEER_BUS_RPC_METHODS.dmSend, { ...frame, to: "owner", toAgentId: "agent_box_claude", targetKind: "operator" }))
      .rejects.toMatchObject({ code: "bad_request" });
    await expect(desk.manager.callRpc("box", PEER_BUS_RPC_METHODS.threadMember, {
      action: "add", thread: "work", member: "claude", originThreadId: "remote-thread",
    })).rejects.toMatchObject({ code: "forbidden" });
    await expect(desk.manager.callRpc("box", PEER_BUS_RPC_METHODS.dmSend, { ...frame, to: "claude", originNode: "third-node" }))
      .rejects.toMatchObject({ code: "forbidden_origin" });
    await expect(desk.manager.callRpc("box", PEER_BUS_RPC_METHODS.dmSend, { ...frame, to: "claude", via: ["desk", "box"] }))
      .rejects.toMatchObject({ code: "loop_detected" });
    await box.db.execute("UPDATE gateway_peer_links SET generation=generation+1 WHERE node_name='desk'");
    await expect(desk.manager.callRpc("box", PEER_BUS_RPC_METHODS.dmSend, { ...frame, to: "claude" }))
      .rejects.toMatchObject({ code: "forbidden" });
    expect(box.received).toHaveLength(0);
  });
});

describe("talk host adds an invitee agent to a host thread", () => {
  it("lets only the dialed host add the invitee's agent; removal and invitee-to-host membership stay forbidden", async () => {
    const desk = await node("desk");
    const box = await node("box");
    await seedAgent(desk.db, "agent_desk_brim", "brim");
    await seedAgent(box.db, "agent_box_claude", "claude");
    // Box is the host (inbound side); desk dialed it (outbound side), like peer-fresh dialing Owner.
    await connect(desk, box);
    expect(await getPeerLink(desk.db, "box")).toMatchObject({ mode: "talk", direction: "outbound" });

    await box.commands.submit(COMMAND_KINDS.threadCreate, { name: "work" }, caller("owner"));
    const remote = await box.bridge.resolveRemoteMember("brim@desk");
    expect(remote).toMatchObject({ node: "desk", linkExists: true });
    await box.bridge.syncRemoteThreadMember("add", "work", remote!, "owner");

    const originThreadId = box.threads.get("work")!;
    const remoteThreadId = desk.threads.get("work")!;
    expect(remoteThreadId).toBeTruthy();
    expect(desk.memberAdds).toEqual([{ name: "work", member: "brim", expectedThreadId: remoteThreadId }]);
    expect(await getPeerSharedThread(box.db, "work", "desk")).toMatchObject({ threadId: originThreadId, remoteThreadId });
    expect(await getPeerSharedThread(desk.db, "work", "box")).toMatchObject({ threadId: remoteThreadId, remoteThreadId: originThreadId });

    // Host removal over a Talk link stays owner-only.
    await expect(box.manager.callRpc("desk", PEER_BUS_RPC_METHODS.threadMember, {
      action: "remove", thread: "work", member: "brim",
    })).rejects.toMatchObject({ code: "forbidden", message: expect.stringContaining("requires an owner link") });
    // The invitee still cannot modify host thread membership.
    await expect(desk.manager.callRpc("box", PEER_BUS_RPC_METHODS.threadMember, {
      action: "add", thread: "work", member: "claude", originThreadId: remoteThreadId,
    })).rejects.toMatchObject({ code: "forbidden", message: expect.stringContaining("requires an owner link") });
    expect(box.memberAdds).toEqual([]);
  });

  it("queues shared-thread posts while the peer is offline and delivers them once in FIFO order on reconnect", async () => {
    const desk = await node("desk");
    const box = await node("box");
    await connect(desk, box);
    await box.commands.submit(COMMAND_KINDS.threadCreate, { name: "work" }, caller("owner"));
    await box.bridge.shareThread("desk", "work");
    const originThreadId = box.threads.get("work")!;
    const remoteThreadId = desk.threads.get("work")!;

    // Drop the live connection so desk is offline while box posts.
    const activeDesk = (box.manager as unknown as { active: Map<string, { ws: { close: () => void } }> }).active.get("desk");
    activeDesk?.ws.close();
    await waitFor(() => !box.manager.isPeerConnected("desk"));

    // Offline admission succeeds instead of failing 503.
    const target = await box.bridge.assertSharedThreadReachable("work");
    expect(target).toEqual({ localThreadId: originThreadId, peers: { desk: remoteThreadId } });

    // Commit three local thread messages and mirror them while desk is away.
    const ids = ["m_off_1", "m_off_2", "m_off_3"];
    const bodies = ["off-1", "off-2", "off-3"];
    const peerTargetsMeta = JSON.stringify({
      peerTargets: { originThreadId, peers: { desk: remoteThreadId } },
    });
    for (let i = 0; i < ids.length; i += 1) {
      await box.db.execute({
        sql: `INSERT INTO core_shared_thread_messages_v1
              (message_id, kind, thread_id, body, from_name, metadata_json, created_at)
              VALUES (?, 'thread', ?, ?, 'owner', ?, ?)`,
        args: [ids[i]!, originThreadId, bodies[i]!, peerTargetsMeta, 1000 + i],
      });
      await box.bridge.mirrorSharedThreadPostSync({
        messageId: ids[i]!,
        threadName: "work",
        caller: caller("owner"),
        body: bodies[i]!,
        expectedThreadId: originThreadId,
        expectedPeers: { desk: remoteThreadId },
      });
    }

    const pendingBefore = await box.db.execute(
      "SELECT message_id, remote_message_id FROM gateway_peer_thread_deliveries WHERE peer_node = 'desk' ORDER BY created_at ASC, rowid ASC",
    );
    expect(pendingBefore.rows.map((r) => [r.message_id, r.remote_message_id])).toEqual([
      ["m_off_1", null],
      ["m_off_2", null],
      ["m_off_3", null],
    ]);
    expect(desk.received).toHaveLength(0);

    // Reconnect desk and verify all three messages drain once in exact FIFO order.
    await waitFor(() => box.manager.isPeerConnected("desk"));
    await box.bridge.flushQueuedThreadsForPeer("desk");
    await waitFor(() => desk.received.length === 3);
    expect(desk.received.map((entry) => entry.request.body)).toEqual(bodies);

    // Re-running flush after delivery must not duplicate messages.
    await box.bridge.flushQueuedThreadsForPeer("desk");
    expect(desk.received).toHaveLength(3);

    const after = await box.db.execute(
      "SELECT message_id, remote_message_id FROM gateway_peer_thread_deliveries WHERE peer_node = 'desk' ORDER BY created_at ASC, rowid ASC",
    );
    expect(after.rows.every((r) => typeof r.remote_message_id === "string" && r.remote_message_id.length > 0)).toBe(true);
  });

  it("preserves mentions and sender kind on replay, serializes overlapping sends, and records terminal refusals without blocking later posts", async () => {
    const desk = await node("desk");
    const box = await node("box");
    await connect(desk, box);
    await box.commands.submit(COMMAND_KINDS.threadCreate, { name: "work" }, caller("owner"));
    await box.bridge.shareThread("desk", "work");
    const originThreadId = box.threads.get("work")!;
    const remoteThreadId = desk.threads.get("work")!;
    const peerTargetsMeta = JSON.stringify({
      peerTargets: { originThreadId, peers: { desk: remoteThreadId } },
    });

    // 1. Offline post with mentions and explicit agent provenance without from_agent_id.
    const activeDesk = (box.manager as unknown as { active: Map<string, { ws: { close: () => void } }> }).active.get("desk");
    activeDesk?.ws.close();
    await waitFor(() => !box.manager.isPeerConnected("desk"));

    await box.db.execute({
      sql: `INSERT INTO core_shared_thread_messages_v1
            (message_id, kind, thread_id, body, from_name, provenance_json, metadata_json, mention_json, created_at)
            VALUES (?, 'thread', ?, ?, 'agent-no-id', ?, ?, ?, ?)`,
      args: [
        "m_parity_1",
        originThreadId,
        "mention replay check",
        JSON.stringify({ from: "agent-no-id", kind: "agent" }),
        peerTargetsMeta,
        JSON.stringify(["alice", "bob"]),
        2000,
      ],
    });
    await box.bridge.mirrorSharedThreadPostSync({
      messageId: "m_parity_1",
      threadName: "work",
      caller: caller("agent-no-id"),
      body: "mention replay check",
      expectedThreadId: originThreadId,
      expectedPeers: { desk: remoteThreadId },
      mention: ["alice", "bob"],
    });
    await waitFor(() => box.manager.isPeerConnected("desk"));
    await box.bridge.flushQueuedThreadsForPeer("desk");
    await waitFor(() => desk.received.length === 1);
    expect(desk.received[0]?.request.mention).toEqual(["alice", "bob"]);
    expect(desk.received[0]?.caller?.kind).toBe(Kind.Agent);

    // 2. Overlapping posts: B arrives while A's RPC is in flight -> A is sent exactly once, then B.
    const origCallRpc = box.manager.callRpc.bind(box.manager);
    const seenDeliveries: string[] = [];
    let releaseA!: () => void;
    let aStarted!: () => void;
    const aGate = new Promise<void>((resolve) => { releaseA = resolve; });
    const aInFlight = new Promise<void>((resolve) => { aStarted = resolve; });
    const spy = vi.spyOn(box.manager, "callRpc").mockImplementation(async (peerNode, method, params) => {
      if (method === PEER_BUS_RPC_METHODS.threadDeliver) {
        const rec = params as { deliveryId?: string };
        seenDeliveries.push(String(rec.deliveryId));
        if (rec.deliveryId === "m_overlap_a") {
          aStarted();
          await aGate;
        }
        if (rec.deliveryId === "m_bad_head") {
          throw new PeerLinkError("bad_request", "permanent refusal", 400);
        }
      }
      return origCallRpc(peerNode, method, params);
    });
    try {
      for (const [id, body, ts] of [
        ["m_overlap_a", "overlap-a", 3000],
        ["m_overlap_b", "overlap-b", 3001],
      ] as const) {
        await box.db.execute({
          sql: `INSERT INTO core_shared_thread_messages_v1
                (message_id, kind, thread_id, body, from_name, provenance_json, metadata_json, mention_json, created_at)
                VALUES (?, 'thread', ?, ?, 'owner', ?, ?, '[]', ?)`,
          args: [id, originThreadId, body, JSON.stringify({ from: "owner", kind: "human" }), peerTargetsMeta, ts],
        });
      }
      const pA = box.bridge.mirrorSharedThreadPostSync({
        messageId: "m_overlap_a",
        threadName: "work",
        caller: caller("owner"),
        body: "overlap-a",
        expectedThreadId: originThreadId,
        expectedPeers: { desk: remoteThreadId },
      });
      await aInFlight;
      const pB = box.bridge.mirrorSharedThreadPostSync({
        messageId: "m_overlap_b",
        threadName: "work",
        caller: caller("owner"),
        body: "overlap-b",
        expectedThreadId: originThreadId,
        expectedPeers: { desk: remoteThreadId },
      });
      releaseA();
      await Promise.all([pA, pB]);
      expect(seenDeliveries).toEqual(["m_overlap_a", "m_overlap_b"]);

      // 3. Permanent 4xx refusal on head post is surfaced on both initial request and retry,
      //    records a terminal marker distinct from receipts, and does not block the next post.
      for (const [id, body, ts] of [
        ["m_bad_head", "bad-head", 4000],
        ["m_after_bad", "after-bad", 4001],
      ] as const) {
        await box.db.execute({
          sql: `INSERT INTO core_shared_thread_messages_v1
                (message_id, kind, thread_id, body, from_name, provenance_json, metadata_json, mention_json, created_at)
                VALUES (?, 'thread', ?, ?, 'owner', ?, ?, '[]', ?)`,
          args: [id, originThreadId, body, JSON.stringify({ from: "owner", kind: "human" }), peerTargetsMeta, ts],
        });
      }
      const badReq = {
        messageId: "m_bad_head",
        threadName: "work",
        caller: caller("owner"),
        body: "bad-head",
        expectedThreadId: originThreadId,
        expectedPeers: { desk: remoteThreadId },
      };
      await expect(box.bridge.mirrorSharedThreadPostSync(badReq)).rejects.toMatchObject({
        code: "bad_request",
        status: 400,
      });
      await expect(box.bridge.mirrorSharedThreadPostSync(badReq)).rejects.toMatchObject({
        code: "bad_request",
        status: 400,
      });
      await box.bridge.mirrorSharedThreadPostSync({
        messageId: "m_after_bad",
        threadName: "work",
        caller: caller("owner"),
        body: "after-bad",
        expectedThreadId: originThreadId,
        expectedPeers: { desk: remoteThreadId },
      });
      const rows = await box.db.execute(
        "SELECT message_id, remote_message_id FROM gateway_peer_thread_deliveries WHERE message_id IN ('m_bad_head', 'm_after_bad') ORDER BY created_at ASC",
      );
      expect(String(rows.rows[0]?.remote_message_id)).toBe("failed:400:bad_request");
      expect(String(rows.rows[1]?.remote_message_id)).not.toMatch(/^failed:/);
      expect(desk.received.map((entry) => entry.request.body)).toContain("after-bad");
    } finally {
      spy.mockRestore();
    }
  });

  it("binds and queues offline peer B even when connected peer A permanently refuses across retry", async () => {
    const alpha = await node("alpha");
    const beta = await node("beta");
    const box = await node("box");
    await connect(alpha, box);
    await connect(beta, box);
    await box.commands.submit(COMMAND_KINDS.threadCreate, { name: "multi" }, caller("owner"));
    await box.bridge.shareThread("alpha", "multi");
    await box.bridge.shareThread("beta", "multi");
    const originThreadId = box.threads.get("multi")!;
    const alphaThreadId = alpha.threads.get("multi")!;
    const betaThreadId = beta.threads.get("multi")!;

    // Drop beta so beta is offline while alpha is connected and permanently refuses.
    const activeBeta = (box.manager as unknown as { active: Map<string, { ws: { close: () => void } }> }).active.get("beta");
    activeBeta?.ws.close();
    await waitFor(() => !box.manager.isPeerConnected("beta"));

    const origCallRpc = box.manager.callRpc.bind(box.manager);
    const spy = vi.spyOn(box.manager, "callRpc").mockImplementation(async (peerNode, method, params) => {
      if (peerNode === "alpha" && method === PEER_BUS_RPC_METHODS.threadDeliver) {
        throw new PeerLinkError("bad_request", "alpha permanent refusal", 400);
      }
      return origCallRpc(peerNode, method, params);
    });
    try {
      const peerTargetsMeta = JSON.stringify({
        peerTargets: { originThreadId, peers: { alpha: alphaThreadId, beta: betaThreadId } },
      });
      await box.db.execute({
        sql: `INSERT INTO core_shared_thread_messages_v1
              (message_id, kind, thread_id, body, from_name, provenance_json, metadata_json, mention_json, created_at)
              VALUES (?, 'thread', ?, ?, 'owner', ?, ?, '[]', ?)`,
        args: ["m_multi_1", originThreadId, "multi-peer post", JSON.stringify({ from: "owner", kind: "human" }), peerTargetsMeta, 5000],
      });
      const req = {
        messageId: "m_multi_1",
        threadName: "multi",
        caller: caller("owner"),
        body: "multi-peer post",
        expectedThreadId: originThreadId,
        expectedPeers: { alpha: alphaThreadId, beta: betaThreadId },
      };

      // Both initial request and retry surface alpha's refusal, while beta still gets its queued binding.
      await expect(box.bridge.mirrorSharedThreadPostSync(req)).rejects.toMatchObject({
        code: "bad_request",
        status: 400,
      });
      await expect(box.bridge.mirrorSharedThreadPostSync(req)).rejects.toMatchObject({
        code: "bad_request",
        status: 400,
      });

      const bindings = await box.db.execute(
        "SELECT peer_node, remote_message_id FROM gateway_peer_thread_deliveries WHERE message_id = 'm_multi_1' ORDER BY peer_node ASC",
      );
      expect(bindings.rows.map((r) => [r.peer_node, r.remote_message_id])).toEqual([
        ["alpha", "failed:400:bad_request"],
        ["beta", null],
      ]);
      expect(alpha.received).toHaveLength(0);
      expect(beta.received).toHaveLength(0);

      // Reconnecting beta drains beta's queued post exactly once.
      await waitFor(() => box.manager.isPeerConnected("beta"));
      await box.bridge.flushQueuedThreadsForPeer("beta");
      await waitFor(() => beta.received.length === 1);
      expect(beta.received.map((entry) => entry.request.body)).toEqual(["multi-peer post"]);
      await box.bridge.flushQueuedThreadsForPeer("beta");
      expect(beta.received).toHaveLength(1);
    } finally {
      spy.mockRestore();
    }
  });
});

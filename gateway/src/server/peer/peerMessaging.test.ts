// @vitest-environment node
import { createServer } from "node:http";
import { applyGatewayDurableTestSchema } from "@server/store/tests/durableTestSchema";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import type { AddressInfo } from "node:net";
import type { Client } from "@libsql/client";
import { afterEach, describe, expect, it } from "vitest";
import { GatewayError, type CommandIntentSender, type GatewayCallerIdentity } from "@server/api/http";
import { handle } from "@server/api/router";
import { COMMAND_KINDS } from "@server/command/ingress";
import { applyCanonicalProjection, type CanonicalProjectionEvent } from "@server/projection/apply";
import { GatewayChangeBus } from "@server/store/changeBus";
import { createGatewayStore } from "@server/store/client";
import { Kind, Locality, Tier, type SendRequest } from "@shared/types";
import { PEER_BUS_RPC_METHODS, PeerBusBridge } from "./busBridge";
import { PeerLinkManager } from "./manager";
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
  return { db, manager, bridge, commands, received, threads, memberAdds, url: `http://127.0.0.1:${(server.address() as AddressInfo).port}` };
}

type Node = Awaited<ReturnType<typeof node>>;

async function connect(desk: Node, box: Node, mode: PeerLinkMode = "talk"): Promise<void> {
  const inbound = await box.manager.createInboundLink("desk", undefined, mode);
  await desk.manager.addOutboundLink("box", box.url, inbound.token, mode);
  await waitFor(() => desk.manager.isPeerConnected("box") && box.manager.isPeerConnected("desk"));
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
});

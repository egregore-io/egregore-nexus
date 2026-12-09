// @vitest-environment node
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import type { AddressInfo } from "node:net";
import type { Client } from "@libsql/client";
import { afterEach, describe, expect, it } from "vitest";
import WebSocket from "ws";

import { COMMAND_KINDS } from "@server/command/ingress";
import { GatewayError, type CommandIntentSender, type GatewayCallerIdentity } from "@server/api/http";
import { issueBearerToken } from "@server/identity/bearer";
import type { HookDecisionsClient } from "@server/hookDecisionsClient.mjs";
import { applyCanonicalProjection, type CanonicalProjectionEvent } from "@server/projection/apply";
import { canonicalMembers, canonicalThreadHistory } from "@server/read/canonical";
import type { SessionFanoutHub } from "@server/stream/sessionFanout";
import { GatewayChangeBus } from "@server/store/changeBus";
import { createGatewayStore } from "@server/store/client";
import { Kind, Locality, Tier, type SendRequest } from "@shared/types";
import { makeDispatch } from "../../routes/api/v1/$";
import { asLocalOperator, testLocalOperatorDeps } from "../../test/localOperator";
import { PeerBusBridge } from "./busBridge";
import { PeerLinkManager } from "./manager";
import { PEER_WS_PATH, type PeerHitlStatusSummary } from "./protocol";
import {
  PeerNodeNameConflictError,
  commitFencedPeerThreadShare,
  consumeInboundPeerInvite,
  createPeerInvite,
  getPeerGrant,
  getPeerLink,
  getPeerSharedThread,
  getPriorSharedThread,
  hashPeerToken,
  listPeerGrants,
  listPeerInvites,
  listPeerLinkSecrets,
  setPeerLinkApproval,
  upsertPeerGrant,
} from "./store";
import {
  authorizeOriginRemoteSessionCaller,
  proxyRemoteSessionAcpRequestRespond,
  proxyRemoteSessionAcpRequestsList,
  proxyRemoteSessionHistory,
  proxyRemoteSessionPrompt,
  registerPeerSessionHandlers,
  resolveRemoteSessionTarget,
  type PeerHomeAuthorizedContext,
} from "./sessionProxy";

interface TalkNode {
  name: string;
  ownerName: string;
  db: Client;
  bus: GatewayChangeBus;
  manager: PeerLinkManager;
  bridge: PeerBusBridge;
  commands: CommandIntentSender;
  dispatch: (request: Request, peerAuth?: PeerHomeAuthorizedContext) => Promise<Response>;
  url: string;
  receivedPrompts: Array<{ auth: PeerHomeAuthorizedContext; body: Record<string, unknown>; senderHeader: string | null }>;
  openHitlItems: Array<Record<string, unknown>>;
  setHitlFailure: (error: Error | null) => void;
  close: () => Promise<void>;
}

const activeNodes: TalkNode[] = [];

afterEach(async () => {
  for (const node of activeNodes.splice(0).reverse()) {
    await node.close().catch(() => undefined);
  }
});

function humanCaller(name: string): GatewayCallerIdentity {
  return {
    id: `human:${name}`,
    name,
    project: "default",
    kind: Kind.Human,
    locality: Locality.Local,
    access: "local",
    principalId: `human:${name}`,
    tier: Tier.Admin,
    sessionId: "local-operator",
    runtimeId: "local-operator",
    scopes: ["admin:*"],
  };
}

async function seedLocalAgent(
  db: Client,
  bus: GatewayChangeBus,
  input: {
    agentId: string;
    name: string;
    sessionId: string;
    runtimeId?: string;
    harness?: string;
    owner?: string;
  },
): Promise<void> {
  const now = Date.now();
  const runtimeId = input.runtimeId ?? input.sessionId;
  await db.execute({
    sql: `INSERT INTO identities (agent_id, name, owner, tier, metadata_json, updated_at)
          VALUES (?, ?, ?, 'agent', ?, ?)`,
    args: [
      input.agentId,
      input.name,
      input.owner ?? null,
      JSON.stringify({
        kind: "agent",
        defaultHarness: input.harness ?? "claude",
        ...(input.owner ? { owner: input.owner } : {}),
      }),
      now,
    ],
  });
  await db.execute({
    sql: `INSERT INTO runtime_descriptors
          (runtime_id, agent_id, session_id, harness, mode, backend, cwd, status, updated_at)
          VALUES (?, ?, ?, ?, 'headless', 'acp', '/tmp', 'online', ?)`,
    args: [runtimeId, input.agentId, input.sessionId, input.harness ?? "claude", now],
  });
  bus.publish("runtime-snapshots");
  bus.publish("fleet-roster");
}

async function waitFor(predicate: () => Promise<boolean> | boolean, timeoutMs = 4_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((r) => setTimeout(r, 20));
  }
  throw new Error("timed out waiting for Talk-only condition");
}

async function jsonRequest(
  node: TalkNode,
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
  const parsed = await res.json().catch(() => null);
  return { status: res.status, body: parsed };
}

async function createTalkNode(name: string, ownerName: string): Promise<TalkNode> {
  const folder = await mkdtemp(join(tmpdir(), `nexus-talk-only-${name}-`));
  const db = await createGatewayStore({ url: pathToFileURL(join(folder, "talk.sqlite")).href });
  const bus = new GatewayChangeBus();
  const threads = new Map<string, { threadId: string; name: string; members: Set<string> }>();
  const seenIdem = new Map<string, string>();
  let seq = 0;
  let threadSeq = 0;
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
      const p = (req ?? {}) as Record<string, unknown>;
      if (kind === COMMAND_KINDS.threadCreate) {
        const threadName = String(p.name ?? "");
        if (threads.has(threadName)) {
          throw new GatewayError(409, `thread already exists: ${threadName}`);
        }
        threadSeq += 1;
        const threadId = `th_${name}_${threadSeq}`;
        const members = new Set<string>(Array.isArray(p.members) ? (p.members as string[]) : []);
        if (caller?.name) members.add(caller.name);
        threads.set(threadName, { threadId, name: threadName, members });
        await projectEvent("thread.declared", {
          threadId,
          name: threadName,
          createdAt: Date.now(),
        });
        await projectEvent("thread.membership.changed", {
          threadId,
          name: threadName,
          members: [...members],
        });
        return null as T;
      }
      if (kind === COMMAND_KINDS.messagePostSend) {
        const sendReq = req as SendRequest & { expectedThreadId?: string };
        const idemKey = opts?.idempotencyKey ?? sendReq.idempotencyKey;
        if (idemKey && seenIdem.has(idemKey)) {
          return { messageId: seenIdem.get(idemKey)! } as T;
        }
        msgSeq += 1;
        const messageId = `m_${name}_${msgSeq}`;
        const fromName = caller?.name ?? ownerName;
        const createdAt = Date.now();
        if (sendReq.to.verb === "post") {
          const row = threads.get(sendReq.to.thread);
          if (!row) throw new GatewayError(404, `thread not found: ${sendReq.to.thread}`);
          if (sendReq.expectedThreadId && sendReq.expectedThreadId !== row.threadId) {
            throw new GatewayError(409, "expectedThreadId mismatch");
          }
          if (idemKey) seenIdem.set(idemKey, messageId);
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
          const byId = sendReq.to.agentId
            ? await db.execute({
                sql: "SELECT agent_id, name FROM identities WHERE agent_id = ? LIMIT 1",
                args: [sendReq.to.agentId],
              })
            : { rows: [] };
          if (!byId.rows[0]) {
            throw new GatewayError(404, "dm recipient not found");
          }
          if (idemKey) seenIdem.set(idemKey, messageId);
          await projectEvent("message.accepted", {
            messageId,
            scope: "dm",
            fromName,
            fromAgentId: caller?.agentId,
            toName: String(byId.rows[0].name),
            toAgentId: String(byId.rows[0].agent_id),
            summary: sendReq.summary,
            body: sendReq.body,
            mention: sendReq.mention ?? [],
            metadata: sendReq.metadata ?? {},
            provenance: {
              from: fromName,
              kind: caller?.kind ?? Kind.Human,
              locality: caller?.locality ?? Locality.Local,
            },
            createdAt,
          });
          return { messageId } as T;
        }
      }
      return null as T;
    },
  };

  const openHitlItems: Array<Record<string, unknown>> = [];
  let hitlFailure: Error | null = null;
  const hookDecisions: HookDecisionsClient = {
    list: async (_sessionId: string) => {
      if (hitlFailure) throw hitlFailure;
      return [...openHitlItems];
    },
    subscribe: (_sessionId: string, callbacks: { onSnapshot?: (frame: unknown) => void }) => {
      callbacks.onSnapshot?.({ items: [...openHitlItems] });
      return () => {};
    },
  } as unknown as HookDecisionsClient;

  const fanout: SessionFanoutHub = {
    subscribe: () => ({ close() {} }),
  } as unknown as SessionFanoutHub;

  let managerRef: PeerLinkManager | undefined;
  const dispatch = asLocalOperator(makeDispatch({
    ...testLocalOperatorDeps,
    db: async () => db,
    readDb: async () => {
      throw new Error("legacy read DB should not be queried in Talk-only tests");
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
  }));

  const server = createServer((req: IncomingMessage, res: ServerResponse) => {
    const chunks: Buffer[] = [];
    req.on("data", (chunk: Buffer) => chunks.push(chunk));
    req.on("end", () => {
      const rawBody = Buffer.concat(chunks);
      const url = new URL(req.url ?? "/", "http://127.0.0.1");
      const headers = new Headers();
      for (const [k, v] of Object.entries(req.headers)) {
        if (Array.isArray(v)) headers.set(k, v.join(", "));
        else if (v !== undefined) headers.set(k, v);
      }
      const method = (req.method ?? "GET").toUpperCase();
      const webReq = new Request(url, {
        method,
        headers,
        ...(method !== "GET" && method !== "HEAD" && rawBody.length > 0 ? { body: rawBody } : {}),
      });
      void dispatch(webReq)
        .then(async (out) => {
          res.statusCode = out.status;
          out.headers.forEach((value, key) => res.setHeader(key, value));
          const buf = Buffer.from(await out.arrayBuffer());
          res.end(buf);
        })
        .catch(() => {
          res.statusCode = 500;
          res.end(JSON.stringify({ error: { code: "internal", message: "server error" } }));
        });
    });
  });

  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const addr = server.address() as AddressInfo;
  const url = `http://127.0.0.1:${addr.port}`;

  const manager = new PeerLinkManager({
    db: () => db,
    localNodeName: name,
    nexusHome: folder,
    machineIdReader: () => `test-machine-${folder}`,
    localOwnerName: () => ownerName,
    publicUrl: url,
    allowTalkMode: true,
    changeBus: bus,
    reconnectInitialMs: 50,
    reconnectMaxMs: 150,
    rosterDebounceMs: 15,
  });
  managerRef = manager;

  server.on("upgrade", (req, socket, head) => {
    const pathname = new URL(req.url ?? "/", "http://127.0.0.1").pathname;
    if (pathname === PEER_WS_PATH) {
      void manager.handleUpgrade(req, socket, head);
      return;
    }
    socket.destroy();
  });

  const bridge = new PeerBusBridge({
    manager,
    db: () => db,
    commands,
    changeBus: bus,
    localOperatorName: () => ownerName,
  });
  bridgeRef = bridge;
  bridge.register();

  const receivedPrompts: TalkNode["receivedPrompts"] = [];
  registerPeerSessionHandlers(manager, {
    db: () => db,
    hookDecisions: () => hookDecisions,
    apiV1: async (request, auth) => dispatch(request, auth),
    prompt: async (request, auth) => {
      const body = (await request.json()) as Record<string, unknown>;
      receivedPrompts.push({ auth, body, senderHeader: request.headers.get("x-nexus-sender") });
      return new Response(JSON.stringify({ ok: true, sender: body.sender }), {
        status: 200,
        headers: {
          "content-type": "application/json",
          "x-nexus-agent-id": auth.target.agentId,
          "x-nexus-session-id": auth.target.sessionId,
          "x-nexus-runtime-id": auth.target.runtimeId,
        },
      });
    },
    interrupt: async (_request, auth) =>
      new Response(JSON.stringify({ ok: true }), {
        status: 200,
        headers: {
          "content-type": "application/json",
          "x-nexus-agent-id": auth.target.agentId,
          "x-nexus-session-id": auth.target.sessionId,
          "x-nexus-runtime-id": auth.target.runtimeId,
        },
      }),
  });

  await manager.start();

  const node: TalkNode = {
    name,
    ownerName,
    db,
    bus,
    manager,
    bridge,
    commands,
    dispatch,
    url,
    receivedPrompts,
    openHitlItems,
    setHitlFailure: (error) => {
      hitlFailure = error;
    },
    close: async () => {
      await manager.stop();
      await new Promise<void>((resolve) => server.close(() => resolve()));
      db.close();
      await rm(folder, { recursive: true, force: true });
    },
  };
  activeNodes.push(node);
  return node;
}

async function reconnectTalkNode(node: TalkNode): Promise<{ manager: PeerLinkManager; bridge: PeerBusBridge }> {
  const manager = new PeerLinkManager({ db: () => node.db, localNodeName: node.name,
    localNodeId: node.manager.localNodeId, localOwnerName: () => node.ownerName, publicUrl: node.url,
    allowTalkMode: true, changeBus: node.bus, reconnectInitialMs: 50, reconnectMaxMs: 150, rosterDebounceMs: 15 });
  const bridge = new PeerBusBridge({ manager, db: () => node.db, commands: node.commands,
    changeBus: node.bus, localOperatorName: () => node.ownerName });
  bridge.register();
  const close = node.close;
  node.close = async () => { await manager.stop(); await close(); };
  await manager.start();
  return { manager, bridge };
}

describe("Talk-only links (approved invites, manual approval, owner boundaries, messaging and thread identity)", () => {
  it("approves own invites, exports all agents, and preserves manual pending, forged-frame and refused-link controls", async () => {
    const earl = await createTalkNode("earl-host", "Earl");
    const dana = await createTalkNode("dana-desktop", "Dana");
    const eve = await createTalkNode("eve-laptop", "Eve");
    const manual = await createTalkNode("manual-peer", "Manual");
    await seedLocalAgent(earl.db, earl.bus, { agentId: "a_shared", name: "shared-bot", sessionId: "s_shared" });
    await seedLocalAgent(earl.db, earl.bus, { agentId: "a_private", name: "private-bot", sessionId: "s_private" });
    const malformed = await jsonRequest(dana, "POST", "/api/v1/links/accept/preview", { inviteCode: "nxinvite_not-valid-base64" });
    expect(malformed.status).toBe(400);
    expect(JSON.stringify(malformed.body)).toContain("invite_malformed");
    const created = await jsonRequest(earl, "POST", "/api/v1/links/invites", { mode: "talk", expiresInMs: 60_000 });
    expect(created.status).toBe(201);
    const inviteCode = (created.body as { inviteCode: string }).inviteCode;
    expect(inviteCode).toMatch(/^nxinvite_/);
    const preview = await jsonRequest(dana, "POST", "/api/v1/links/accept/preview", { inviteCode });
    expect(preview.status).toBe(200);
    expect(preview.body).toMatchObject({ machine: "earl-host", owner: "Earl", mode: "talk",
      fingerprint: earl.manager.localFingerprint, status: "valid" });
    expect((await jsonRequest(dana, "POST", "/api/v1/links/accept", { inviteCode })).status).toBe(201);
    await waitFor(async () => (await earl.manager.listLinks()).some(link =>
      link.node === "dana-desktop" && link.approvalState === "approved" && link.status === "connected"));
    await waitFor(async () => {
      const members = await canonicalMembers(dana.db);
      return ["shared-bot@earl-host", "private-bot@earl-host"].every(name => members.some(member => member.name === name && member.presence === "online"));
    });
    const used = await jsonRequest(eve, "POST", "/api/v1/links/accept/preview", { inviteCode });
    expect(used.status).toBe(409);
    expect(JSON.stringify(used.body)).toContain("invite_used");

    // Manual links retain independent host approval; own-invite approval must not upgrade them.
    const pair = await earl.manager.createInboundLink("manual-peer", undefined, "talk");
    await setPeerLinkApproval(earl.db, "manual-peer", "pending");
    await manual.manager.acceptInvite({ node: "earl-host", url: earl.url, token: pair.token, mode: "talk" });
    const pendingConnected = async () => (await earl.manager.listLinks()).some(link =>
      link.node === "manual-peer" && link.approvalState === "pending" && link.status === "connected");
    await waitFor(pendingConnected);
    expect((await jsonRequest(manual, "POST", "/api/v1/links/earl-host/approve")).status).toBe(403);
    const socket = () => (manual.manager as unknown as {
      active: Map<string, { ws: { send(data: string): void } }>;
    }).active.get("earl-host")!.ws;
    socket().send(JSON.stringify({ t: "peer.approval", state: "approved", ownerName: "Manual" }));
    await new Promise(resolve => setTimeout(resolve, 120));
    expect((await getPeerLink(earl.db, "manual-peer"))?.approvalState).toBe("pending");
    await waitFor(pendingConnected);
    socket().send(JSON.stringify({ t: "peer.welcome", linkProtocolVersion: 2, version: 1, node: "manual-peer", approvalState: "approved", capabilities: [] }));
    await new Promise(resolve => setTimeout(resolve, 120));
    expect((await getPeerLink(earl.db, "manual-peer"))?.approvalState).toBe("pending");
    await waitFor(pendingConnected);
    await expect(manual.manager.callRpc("earl-host", "session.history", {}))
      .rejects.toMatchObject({ code: "link_pending_approval", status: 403 });
    expect((await canonicalMembers(manual.db)).filter(member => member.name.endsWith("@earl-host"))).toHaveLength(0);
    expect((await jsonRequest(earl, "POST", "/api/v1/links/manual-peer/approve")).status).toBe(200);
    await waitFor(async () => (await canonicalMembers(manual.db)).some(member => member.name === "private-bot@earl-host"));

    const invitation = await earl.manager.createInvite({ node: "eve-laptop", mode: "talk", expiresInMs: 60_000 });
    await eve.manager.acceptInvite({ inviteCode: invitation.inviteCode });
    await waitFor(async () => (await earl.manager.listLinks()).some(link => link.node === "eve-laptop" && link.approvalState === "approved"));
    expect((await jsonRequest(earl, "POST", "/api/v1/links/eve-laptop/refuse")).status).toBe(200);
    await waitFor(async () => (await eve.manager.listLinks()).some(link => link.node === "earl-host" && link.approvalState === "refused"));
    const refused = await jsonRequest(eve, "POST", "/api/v1/links/accept/preview", { inviteCode: invitation.inviteCode });
    expect(refused.status).toBe(403);
    expect(JSON.stringify(refused.body)).toContain("invite_refused");
    await expect(eve.manager.callRpc("earl-host", "bus.dm.send", { toAgentId: "a_shared", body: "refused" }))
      .rejects.toMatchObject({ code: "peer_unreachable", status: 503 });
  });

  it("blocks raw terminal streams/recordings on Talk (keeping Owner separate), enforces Owner-only HITL, serves real sanitized hitl-status without false idle, and aborts streams when the link is refused", async () => {
    const earl = await createTalkNode("earl-host", "Earl");
    const dana = await createTalkNode("dana-desktop", "Dana");
    const ownerLaptop = await createTalkNode("earl-laptop", "Earl");
    await seedLocalAgent(earl.db, earl.bus, { agentId: "a_shared", name: "shared-bot", sessionId: "s_shared" });
    await seedLocalAgent(earl.db, earl.bus, { agentId: "a_private", name: "private-bot", sessionId: "s_private" });

    // Session operations retain historical nonmessaging policy independently of roster visibility.
    const inv = await earl.manager.createInvite({
      node: "dana-desktop",
      mode: "talk",
    });
    await dana.manager.acceptInvite({ inviteCode: inv.inviteCode });
    await waitFor(async () =>
      (await earl.manager.listLinks()).some((l) => l.node === "dana-desktop" && l.status === "connected"),
    );
    await earl.manager.approveLink("dana-desktop");
    await waitFor(async () =>
      (await canonicalMembers(dana.db)).some((m) => m.name === "shared-bot@earl-host" && m.presence === "online"),
    );

    // Legacy session policy is persisted directly; retired grant routes are not setup APIs.
    await upsertPeerGrant(earl.db, { node: "dana-desktop", subjectKind: "agent", subjectId: "a_shared",
      capabilities: ["session.read", "session.prompt", "session.interrupt"] });

    // Connect Owner link for explicit Owner vs Talk contrast.
    const ownerPair = await earl.manager.createInboundLink("earl-laptop", undefined, "owner");
    await ownerLaptop.manager.addOutboundLink("earl-host", earl.url, ownerPair.token, "owner");
    await waitFor(async () =>
      (await canonicalMembers(ownerLaptop.db)).some((m) => m.name === "shared-bot@earl-host" && m.presence === "online"),
    );

    // 1. Raw terminal boundary on production `makeDispatch` route:
    //    Talk is DENIED (403) for `view=terminal` and `/recording`; Owner is ALLOWED (200).
    const talkTerminal = await dana.dispatch(
      new Request(
        "http://127.0.0.1/api/v1/agent-sessions/s_shared/events?agentId=a_shared&expectedSessionId=s_shared&view=terminal&node=earl-host",
      ),
    );
    expect(talkTerminal.status).toBe(403);

    const talkRecording = await dana.dispatch(
      new Request(
        "http://127.0.0.1/api/v1/agent-sessions/s_shared/recording?agentId=a_shared&expectedSessionId=s_shared&node=earl-host",
      ),
    );
    expect(talkRecording.status).toBe(403);

    // Also verify home-side defense-in-depth rejects `view=terminal` directly over peer stream.
    const authz = authorizeOriginRemoteSessionCaller(humanCaller("Dana"), "dana-desktop", "session.prompt");
    expect(authz.ok).toBe(true);
    if (!authz.ok) throw new Error("unexpected");
    const resolved = await resolveRemoteSessionTarget(dana.db, { node: "earl-host", agentId: "a_shared" });
    expect(resolved && "target" in resolved).toBe(true);
    if (!resolved || !("target" in resolved)) throw new Error("missing target");
    const target = resolved.target;

    const ownerTermAbort = new AbortController();
    const ownerTerminal = await ownerLaptop.dispatch(
      new Request(
        "http://127.0.0.1/api/v1/agent-sessions/s_shared/events?agentId=a_shared&expectedSessionId=s_shared&view=terminal&node=earl-host",
        { signal: ownerTermAbort.signal },
      ),
    );
    expect(ownerTerminal.status).toBe(200);
    ownerTermAbort.abort();

    // 2. Approved chat view (`view=agui`) succeeds 200 on Talk and registers Dana in `inUse`.
    const sseAbort = new AbortController();
    const sseRes = await dana.dispatch(
      new Request(
        "http://127.0.0.1/api/v1/agent-sessions/s_shared/events?agentId=a_shared&expectedSessionId=s_shared&view=agui&node=earl-host",
        { signal: sseAbort.signal },
      ),
    );
    expect(sseRes.status).toBe(200);
    const reader = sseRes.body!.getReader();
    const firstChunk = await reader.read();
    expect(firstChunk.done).toBe(false);

    const linkDetail = await jsonRequest(earl, "GET", "/api/v1/links/dana-desktop");
    expect(linkDetail.status).toBe(200);
    expect((linkDetail.body as { inUse: Array<Record<string, unknown>> }).inUse).toEqual([
      expect.objectContaining({
        peerNode: "dana-desktop",
        agentId: "a_shared",
        sessionId: "s_shared",
      }),
    ]);

    // 3. Prompt carries sender identity `Dana@dana-desktop` (non-admin delegated peer) & updates `lastPrompter`.
    const promptRes = await proxyRemoteSessionPrompt(dana.manager, target, authz.peerCaller, {
      text: "please check the failing build",
    });
    expect(promptRes.status).toBe(200);
    expect(earl.receivedPrompts).toHaveLength(1);
    expect(earl.receivedPrompts[0]!.auth.caller.name).toBe("Dana@dana-desktop");
    expect(earl.receivedPrompts[0]!.auth.caller.tier).toBe(Tier.Agent);
    expect(earl.receivedPrompts[0]!.senderHeader).toBe("Dana@dana-desktop");

    const presence = await jsonRequest(earl, "GET", "/api/v1/agent-sessions/s_shared/presence?agentId=a_shared");
    expect(presence.status).toBe(200);
    expect((presence.body as { lastPrompter: Record<string, unknown> }).lastPrompter).toMatchObject({
      callerName: "Dana",
      callerQualified: "Dana@dana-desktop",
      peerNode: "dana-desktop",
    });

    // 4. Ungranted `a_private` is denied 403.
    const privHistory = await proxyRemoteSessionHistory(
      dana.manager,
      {
        ...target,
        agentId: "a_private",
        sessionId: "s_private",
        runtimeId: "s_private",
        remoteName: "private-bot",
        qualifiedName: "private-bot@earl-host",
      },
      authz.peerCaller,
      {},
    );
    expect(privHistory.status).toBe(403);

    // 5. Owner-only raw HITL: Dana cannot list/respond EVEN IF SQLite `peer_grants` is tampered.
    earl.openHitlItems.push({
      requestId: "req_secret_1",
      sessionId: "s_shared",
      runtimeId: "s_shared",
      agentId: "a_shared",
      tool: "bash",
      command: "rm -rf /secret",
    });
    await earl.db.execute({
      sql: "UPDATE peer_grants SET capabilities_json = ? WHERE node_name = 'dana-desktop' AND subject_id = 'a_shared'",
      args: [JSON.stringify(["session.read", "session.prompt", "session.interrupt", "dm", "session.hitl"])],
    });
    expect((await proxyRemoteSessionAcpRequestsList(dana.manager, target, authz.peerCaller)).status).toBe(403);
    expect(
      (await proxyRemoteSessionAcpRequestRespond(dana.manager, target, authz.peerCaller, "req_secret_1", { decision: "allow" })).status,
    ).toBe(403);

    // 6. Production `GET /api/v1/sessions/:id/hitl-status`:
    //    - Returns `waiting_on_owner` with ZERO tool argument / requestId leakage when pending.
    //    - Returns `idle` when hookDecisions genuinely reports 0 pending items.
    //    - Fails closed with 503 (`hitl_status_unavailable`) when home hookDecisions fails (NEVER false 200 idle!).
    const waitingRes = await jsonRequest(dana, "GET", "/api/v1/sessions/s_shared/hitl-status?agentId=a_shared&node=earl-host");
    expect(waitingRes.status).toBe(200);
    expect(waitingRes.body as PeerHitlStatusSummary).toMatchObject({
      state: "waiting_on_owner",
      ownerName: "Earl",
      pendingCount: 1,
    });
    expect(JSON.stringify(waitingRes.body)).not.toContain("rm -rf");
    expect(JSON.stringify(waitingRes.body)).not.toContain("req_secret_1");

    earl.openHitlItems.length = 0;
    const idleRes = await jsonRequest(dana, "GET", "/api/v1/sessions/s_shared/hitl-status?agentId=a_shared&node=earl-host");
    expect(idleRes.status).toBe(200);
    expect(idleRes.body as PeerHitlStatusSummary).toMatchObject({
      state: "idle",
      ownerName: "Earl",
      pendingCount: 0,
    });

    earl.setHitlFailure(new Error("hook decisions socket down"));
    const unavailableRes = await jsonRequest(dana, "GET", "/api/v1/sessions/s_shared/hitl-status?agentId=a_shared&node=earl-host");
    expect(unavailableRes.status).toBe(503);
    expect(JSON.stringify(unavailableRes.body)).toContain("hitl_status_unavailable");
    earl.setHitlFailure(null);

    // Refusal closes current streams and live authority despite retained session policy and cached roster.
    const refused = await jsonRequest(earl, "POST", "/api/v1/links/dana-desktop/refuse");
    expect(refused.status).toBe(200);

    // Drain any buffered keep-alive chunk until stream closes.
    let done = false;
    for (let i = 0; i < 8; i += 1) {
      const next = await reader.read();
      if (next.done) {
        done = true;
        break;
      }
    }
    expect(done).toBe(true);
    sseAbort.abort();

    expect(earl.manager.getActiveSessionPresence({ node: "dana-desktop" })).toHaveLength(0);
    await waitFor(async () =>
      (await getPeerLink(dana.db, "earl-host"))?.approvalState === "refused",
    );
    expect((await getPeerLink(earl.db, "dana-desktop"))?.approvalState).toBe("refused");
    expect(dana.manager.isPeerConnected("earl-host")).toBe(false);
    expect(earl.manager.isPeerConnected("dana-desktop")).toBe(false);
    await expect(dana.manager.callRpc("earl-host", "session.history", { agentId: "a_shared", sessionId: "s_shared" }))
      .rejects.toMatchObject({ code: "peer_unreachable", status: 503 });
    expect((await earl.manager.listLinks()).some((l) => l.node === "dana-desktop")).toBe(true);
  });

  it("permits agent DMs without grants, retains host thread controls, and reconciles established mappings on reconnect", async () => {
    const earl = await createTalkNode("earl-host", "Earl");
    const dana = await createTalkNode("dana-desktop", "Dana");
    await seedLocalAgent(earl.db, earl.bus, { agentId: "a_shared", name: "shared-bot", sessionId: "s_shared" });
    await seedLocalAgent(earl.db, earl.bus, { agentId: "a_private", name: "private-bot", sessionId: "s_private" });
    for (const name of ["ops", "offline-ops", "new-offline"]) {
      await earl.commands.submit(COMMAND_KINDS.threadCreate, { name }, humanCaller("Earl"));
    }
    const invitation = await earl.manager.createInvite({ node: "dana-desktop", mode: "talk" });
    await dana.manager.acceptInvite({ inviteCode: invitation.inviteCode });
    await waitFor(async () => (await canonicalMembers(dana.db)).some(member => member.name === "private-bot@earl-host"));
    for (const thread of ["ops", "offline-ops"]) {
      expect((await jsonRequest(earl, "POST", "/api/v1/links/dana-desktop/threads", { thread })).status).toBe(201);
    }
    for (const [agentId, name] of [["a_shared", "shared-bot"], ["a_private", "private-bot"]]) {
      expect((await jsonRequest(dana, "POST", "/api/v1/messages", {
        to: { verb: "dm", agentId, name: `${name}@earl-host` }, body: `hello ${name}`,
      })).status).toBe(201);
    }
    const dmRows = await earl.db.execute("SELECT to_agent_id FROM bus_messages WHERE kind='dm'");
    expect(dmRows.rows.map(row => row.to_agent_id).sort()).toEqual(["a_private", "a_shared"]);
    await expect(dana.manager.callRpc("earl-host", "bus.dm.send", {
      deliveryId: "operator-control", originNode: "dana-desktop", via: ["dana-desktop"],
      to: "Earl", toAgentId: "a_shared", targetKind: "operator", from: "Dana", body: "mixed recipient envelope",
    })).rejects.toMatchObject({ code: "bad_request", status: 400 });

    const original = await getPeerSharedThread(earl.db, "ops", "dana-desktop");
    for (const params of [
      { action: "share", thread: "unapproved-thread", originThreadId: "th_fake" },
      { action: "share", thread: "ops", originThreadId: "th_replacement" },
      { action: "unshare", thread: "ops" },
    ]) {
      await expect(dana.manager.callRpc("earl-host", "bus.thread.share", params))
        .rejects.toMatchObject({ code: "forbidden", status: 403 });
    }
    await expect(dana.manager.callRpc("earl-host", "bus.thread.member", {
      action: "add", thread: "ops", member: "private-bot", originThreadId: "th_fake",
    })).rejects.toMatchObject({ code: "forbidden", status: 403 });
    expect(await getPeerSharedThread(earl.db, "ops", "dana-desktop")).toEqual(original);
    expect((await jsonRequest(dana, "POST", "/api/v1/messages", {
      to: { verb: "post", thread: "ops" }, body: "hello from Dana",
    })).status).toBe(201);
    expect((await canonicalThreadHistory(earl.db, "ops", { limit: 20 })).rows[0]?.body).toBe("hello from Dana");
    expect((await jsonRequest(earl, "DELETE", "/api/v1/links/dana-desktop/threads/ops")).status).toBe(200);
    await waitFor(async () => !(await getPeerSharedThread(dana.db, "ops", "earl-host")));
    await expect(dana.manager.callRpc("earl-host", "bus.thread.deliver", {
      deliveryId: "after-unshare", originNode: "dana-desktop", via: ["dana-desktop"], thread: "ops",
      originThreadId: original!.remoteThreadId, expectedRemoteThreadId: original!.threadId, from: "Dana", body: "blocked",
    })).rejects.toMatchObject({ code: "forbidden", status: 403 });

    const offlineMapping = await getPeerSharedThread(earl.db, "offline-ops", "dana-desktop");
    await dana.manager.stop();
    await waitFor(async () => !earl.manager.isPeerConnected("dana-desktop"));
    expect((await jsonRequest(earl, "POST", "/api/v1/links/dana-desktop/threads", { thread: "new-offline" })).status).toBe(503);
    const reconnected = await reconnectTalkNode(dana);
    await waitFor(async () => reconnected.manager.isPeerConnected("earl-host") && earl.manager.isPeerConnected("dana-desktop"));
    await earl.bridge.syncSharedThreadsForPeer("dana-desktop");
    expect(await getPeerSharedThread(earl.db, "offline-ops", "dana-desktop")).toEqual(offlineMapping);
    await reconnected.manager.callRpc("earl-host", "bus.thread.deliver", {
      deliveryId: "after-reconnect", originNode: "dana-desktop", via: ["dana-desktop"], thread: "offline-ops",
      originThreadId: offlineMapping!.remoteThreadId, expectedRemoteThreadId: offlineMapping!.threadId,
      from: "Dana", body: "reconciled after reconnect",
    });
    expect((await canonicalThreadHistory(earl.db, "offline-ops", { limit: 20 })).rows[0]?.body).toBe("reconciled after reconnect");
  });

  it("pins established thread incarnations across reconnect, preserves offline unshare tombstones, and enforces local hitl-status session ACL", async () => {
    const earl = await createTalkNode("earl-host", "Earl");
    const dana = await createTalkNode("dana-desktop", "Dana");
    await seedLocalAgent(earl.db, earl.bus, {
      agentId: "a_owned",
      name: "owned-bot",
      sessionId: "s_owned",
      owner: "Earl",
    });

    // (d) Local GET /api/v1/sessions/:id/hitl-status enforces exact session ACL:
    //     non-owner caller gets 403, message:read-only gets 403, owner gets 200.
    const intruderBearer = await issueBearerToken(
      {
        actor: {
          id: "a_intruder",
          name: "intruder",
          project: "default",
          kind: Kind.Agent,
          locality: Locality.Local,
          access: "local",
          principalId: "agent:a_intruder",
          agentId: "a_intruder",
          sessionId: "s_intruder",
          runtimeId: "r_intruder",
          tier: Tier.Agent,
          scopes: ["agent:read", "message:read"],
        },
        scopes: ["agent:read"],
      },
      { db: earl.db, now: Date.now },
    );
    const intruderRes = await earl.dispatch(
      new Request("http://127.0.0.1/api/v1/sessions/s_owned/hitl-status?agentId=a_owned", {
        headers: { authorization: `Bearer ${intruderBearer.accessToken}` },
      }),
    );
    expect(intruderRes.status).toBe(403);

    const readOnlyOwnerBearer = await issueBearerToken(
      {
        actor: {
          id: "human:Earl",
          name: "Earl",
          project: "default",
          kind: Kind.Human,
          locality: Locality.Local,
          access: "local",
          principalId: "human:Earl",
          tier: Tier.Agent,
          scopes: ["message:read"],
        },
        scopes: ["message:read"],
      },
      { db: earl.db, now: Date.now },
    );
    const missingScopeRes = await earl.dispatch(
      new Request("http://127.0.0.1/api/v1/sessions/s_owned/hitl-status?agentId=a_owned", {
        headers: { authorization: `Bearer ${readOnlyOwnerBearer.accessToken}` },
      }),
    );
    expect(missingScopeRes.status).toBe(403);

    const ownerHitlRes = await jsonRequest(earl, "GET", "/api/v1/sessions/s_owned/hitl-status?agentId=a_owned");
    expect(ownerHitlRes.status).toBe(200);
    expect(ownerHitlRes.body as PeerHitlStatusSummary).toMatchObject({
      state: "idle",
      ownerName: "Earl",
      pendingCount: 0,
    });

    const inv = await earl.manager.createInvite({ node: "dana-desktop", mode: "talk" });
    await dana.manager.acceptInvite({ inviteCode: inv.inviteCode });
    await waitFor(async () => earl.manager.isPeerConnected("dana-desktop"));
    for (const name of ["replaced", "valid", "offline-unshare"]) {
      await earl.commands.submit(COMMAND_KINDS.threadCreate, { name }, humanCaller("Earl"));
      expect((await jsonRequest(earl, "POST", "/api/v1/links/dana-desktop/threads", { thread: name })).status).toBe(201);
    }
    const original = (await getPeerSharedThread(earl.db, "replaced", "dana-desktop"))!;
    const valid = (await getPeerSharedThread(earl.db, "valid", "dana-desktop"))!;
    await dana.manager.stop();
    await waitFor(async () => !earl.manager.isPeerConnected("dana-desktop"));
    await earl.db.execute("UPDATE threads SET thread_id='th_replacement' WHERE name='replaced'");
    expect((await jsonRequest(earl, "DELETE", "/api/v1/links/dana-desktop/threads/offline-unshare")).status).toBe(200);
    expect(await getPriorSharedThread(earl.db, "offline-unshare", "dana-desktop")).toBeTruthy();
    const reconnected = await reconnectTalkNode(dana);
    await waitFor(async () => reconnected.manager.isPeerConnected("earl-host") && earl.manager.isPeerConnected("dana-desktop"));
    await earl.bridge.syncSharedThreadsForPeer("dana-desktop");
    await waitFor(async () => !(await getPeerSharedThread(dana.db, "offline-unshare", "earl-host")));
    expect(await getPeerSharedThread(earl.db, "replaced", "dana-desktop")).toEqual(original);
    expect((await getPeerSharedThread(dana.db, "replaced", "earl-host"))?.remoteThreadId).toBe(original.threadId);
    await expect(earl.bridge.shareThread("dana-desktop", "replaced", "Earl", original.threadId))
      .rejects.toMatchObject({ code: "thread_identity_mismatch", status: 409 });
    await expect(reconnected.manager.callRpc("earl-host", "bus.thread.deliver", {
      deliveryId: "stale-local-incarnation", originNode: "dana-desktop", via: ["dana-desktop"],
      thread: "replaced", originThreadId: original.remoteThreadId, expectedRemoteThreadId: original.threadId,
      from: "Dana", body: "must not adopt replacement",
    })).rejects.toMatchObject({ code: "thread_identity_mismatch", status: 409 });
    expect((await jsonRequest(earl, "POST", "/api/v1/links/dana-desktop/threads", { thread: "offline-unshare" })).status).toBe(409);
    await reconnected.manager.callRpc("earl-host", "bus.thread.deliver", {
      deliveryId: "valid-reconnect", originNode: "dana-desktop", via: ["dana-desktop"], thread: "valid",
      originThreadId: valid.remoteThreadId, expectedRemoteThreadId: valid.threadId, from: "Dana", body: "valid mapping",
    });
    expect((await canonicalThreadHistory(earl.db, "valid", { limit: 10 })).rows[0]?.body).toBe("valid mapping");
  });

  it("tombstones offline threads before first materialization and keeps a live control share usable", async () => {
    const earl = await createTalkNode("earl-host", "Earl");
    const dana = await createTalkNode("dana-desktop", "Dana");
    for (const name of ["premat-one", "premat-two", "premat-control"]) {
      await earl.commands.submit(COMMAND_KINDS.threadCreate, { name }, humanCaller("Earl"));
    }
    const invitation = await earl.manager.createInvite({ node: "dana-desktop", mode: "talk" });
    await dana.manager.acceptInvite({ inviteCode: invitation.inviteCode });
    await waitFor(async () => earl.manager.isPeerConnected("dana-desktop"));
    await dana.manager.stop();
    await waitFor(async () => !earl.manager.isPeerConnected("dana-desktop"));
    expect((await earl.db.execute("SELECT 1 FROM peer_shared_threads")).rows).toHaveLength(0);
    for (const thread of ["premat-one", "premat-two"]) {
      expect((await jsonRequest(earl, "POST", "/api/v1/links/dana-desktop/threads", { thread })).status).toBe(503);
      expect((await jsonRequest(earl, "DELETE", `/api/v1/links/dana-desktop/threads/${thread}`)).status).toBe(200);
      expect(await getPriorSharedThread(earl.db, thread, "dana-desktop")).toBeTruthy();
    }
    const reconnected = await reconnectTalkNode(dana);
    await waitFor(async () => reconnected.manager.isPeerConnected("earl-host") && earl.manager.isPeerConnected("dana-desktop"));
    await earl.bridge.syncSharedThreadsForPeer("dana-desktop");
    for (const thread of ["premat-one", "premat-two"]) {
      expect((await dana.db.execute({ sql: "SELECT 1 FROM threads WHERE name=?", args: [thread] })).rows).toHaveLength(0);
      expect(await getPeerSharedThread(earl.db, thread, "dana-desktop")).toBeUndefined();
      const retry = await jsonRequest(earl, "POST", "/api/v1/links/dana-desktop/threads", { thread });
      expect(retry.status).toBe(409);
      expect(JSON.stringify(retry.body)).toContain("thread_unshared");
    }
    expect((await jsonRequest(earl, "POST", "/api/v1/links/dana-desktop/threads", { thread: "premat-control" })).status).toBe(201);
    expect(await getPeerSharedThread(dana.db, "premat-control", "earl-host")).toBeTruthy();
    const mapping = (await getPeerSharedThread(earl.db, "premat-control", "dana-desktop"))!;
    await reconnected.manager.callRpc("earl-host", "bus.thread.deliver", {
      deliveryId: "premat-control-post", originNode: "dana-desktop", via: ["dana-desktop"], thread: "premat-control",
      originThreadId: mapping.remoteThreadId, expectedRemoteThreadId: mapping.threadId, from: "Dana", body: "live control",
    });
    expect((await canonicalThreadHistory(earl.db, "premat-control", { limit: 10 })).rows[0]?.body).toBe("live control");
  });

  it("fails closed with share_revoked and compensates when a current unshare races an in-flight share RPC", async () => {
    const earl = await createTalkNode("earl-host", "Earl");
    const dana = await createTalkNode("dana-desktop", "Dana");
    await earl.commands.submit(COMMAND_KINDS.threadCreate, { name: "inflight-revoke" }, humanCaller("Earl"));
    await earl.commands.submit(COMMAND_KINDS.threadCreate, { name: "inflight-revoke-direct" }, humanCaller("Earl"));

    const inv = await earl.manager.createInvite({ node: "dana-desktop", mode: "talk" });
    await dana.manager.acceptInvite({ inviteCode: inv.inviteCode });
    await waitFor(async () =>
      (await earl.manager.listLinks()).some((l) => l.node === "dana-desktop" && l.status === "connected"),
    );
    await earl.manager.approveLink("dana-desktop");
    await waitFor(async () =>
      (await dana.manager.listLinks()).some((l) => l.node === "earl-host" && l.approvalState === "approved"),
    );

    const pausedByThread = new Map<
      string,
      { markEntered: () => void; waitRelease: Promise<void>; release: () => void }
    >();
    const setupPause = (threadName: string) => {
      let markEntered!: () => void;
      const entered = new Promise<void>((resolve) => {
        markEntered = resolve;
      });
      let release!: () => void;
      const waitRelease = new Promise<void>((resolve) => {
        release = resolve;
      });
      pausedByThread.set(threadName, { markEntered, waitRelease, release });
      return { entered, release };
    };

    const unshareRpcCalls: string[] = [];
    const origCallRpc = earl.manager.callRpc.bind(earl.manager);
    earl.manager.callRpc = (async <T = unknown>(
      node: string,
      method: string,
      params: unknown,
      timeoutMs?: number,
    ): Promise<T> => {
      const p = params && typeof params === "object" ? (params as Record<string, unknown>) : undefined;
      if (method === "bus.thread.share" && p?.action === "unshare" && typeof p.thread === "string") {
        unshareRpcCalls.push(p.thread);
        return origCallRpc(node, method, params, timeoutMs) as Promise<T>;
      }
      if (method === "bus.thread.share" && p?.action === "share" && typeof p.thread === "string") {
        const pause = pausedByThread.get(p.thread);
        const res = await origCallRpc(node, method, params, timeoutMs);
        if (pause) {
          pause.markEntered();
          await pause.waitRelease;
        }
        return res as T;
      }
      return origCallRpc(node, method, params, timeoutMs) as Promise<T>;
    }) as typeof earl.manager.callRpc;

    // A current unshare must win over the already acknowledged remote creation.
    const firstPause = setupPause("inflight-revoke");
    const shareRequest = jsonRequest(earl, "POST", "/api/v1/links/dana-desktop/threads", { thread: "inflight-revoke" });
    try {
      await firstPause.entered;
      expect(await getPeerSharedThread(dana.db, "inflight-revoke", "earl-host")).toBeTruthy();
      expect((await jsonRequest(earl, "DELETE", "/api/v1/links/dana-desktop/threads/inflight-revoke")).status).toBe(200);
    } finally {
      firstPause.release();
    }
    const response = await shareRequest;
    expect(response.status).toBe(409);
    expect(JSON.stringify(response.body)).toContain("share_revoked");
    expect(unshareRpcCalls).toContain("inflight-revoke");
    expect(await getPeerSharedThread(earl.db, "inflight-revoke", "dana-desktop")).toBeUndefined();
    expect(await getPeerSharedThread(dana.db, "inflight-revoke", "earl-host")).toBeUndefined();
    expect(await getPriorSharedThread(earl.db, "inflight-revoke", "dana-desktop")).toBeTruthy();

    // The public bridge method enforces the same atomic fence with an exact local ID.
    const directRow = await earl.db.execute("SELECT thread_id FROM threads WHERE name='inflight-revoke-direct'");
    const secondPause = setupPause("inflight-revoke-direct");
    const sharePromise = earl.bridge.shareThread("dana-desktop", "inflight-revoke-direct", "Earl", String(directRow.rows[0]!.thread_id));
    try {
      await secondPause.entered;
      expect((await jsonRequest(earl, "DELETE", "/api/v1/links/dana-desktop/threads/inflight-revoke-direct")).status).toBe(200);
    } finally {
      secondPause.release();
    }
    await expect(sharePromise).rejects.toMatchObject({ code: "share_revoked", status: 409 });
    expect(unshareRpcCalls).toContain("inflight-revoke-direct");
    expect(await getPeerSharedThread(earl.db, "inflight-revoke-direct", "dana-desktop")).toBeUndefined();
    expect(await getPeerSharedThread(dana.db, "inflight-revoke-direct", "earl-host")).toBeUndefined();
    expect(await getPriorSharedThread(earl.db, "inflight-revoke-direct", "dana-desktop")).toBeTruthy();
  });

  it("fences compensating unshare by thread incarnation/generation and rejects late tombstones atomically in commitFencedPeerThreadShare", async () => {
    const earl = await createTalkNode("earl-host", "Earl");
    const dana = await createTalkNode("dana-desktop", "Dana");
    await earl.commands.submit(COMMAND_KINDS.threadCreate, { name: "incarnation-check" }, humanCaller("Earl"));
    await earl.commands.submit(COMMAND_KINDS.threadCreate, { name: "atomic-tomb" }, humanCaller("Earl"));

    const inv = await earl.manager.createInvite({ node: "dana-desktop", mode: "talk" });
    await dana.manager.acceptInvite({ inviteCode: inv.inviteCode });
    await waitFor(async () =>
      (await earl.manager.listLinks()).some((l) => l.node === "dana-desktop" && l.status === "connected"),
    );
    await earl.manager.approveLink("dana-desktop");
    await waitFor(async () =>
      (await dana.manager.listLinks()).some((l) => l.node === "earl-host" && l.approvalState === "approved"),
    );

    // Materialize an immutable mapping without any per-thread grant.
    const shareRes = await earl.bridge.shareThread("dana-desktop", "incarnation-check", "Earl");
    expect(shareRes.shared).toBe(true);
    const activeDanaShare = await getPeerSharedThread(dana.db, "incarnation-check", "earl-host");
    expect(activeDanaShare?.threadId).toBeTruthy();
    expect(activeDanaShare?.remoteThreadId).toBeTruthy();

    // 1. Stale compensating unshare with mismatched originThreadId or expectedRemoteThreadId
    //    must NOT tombstone or revoke the active share incarnation on Dana!
    const staleOriginRes = await earl.manager.callRpc<{ ok: boolean; shared: boolean }>(
      "dana-desktop",
      "bus.thread.share",
      {
        action: "unshare",
        thread: "incarnation-check",
        originNode: "earl-host",
        originThreadId: "th_stale_origin",
        expectedRemoteThreadId: activeDanaShare!.threadId,
      },
    );
    expect(staleOriginRes).toEqual({ ok: true, thread: "incarnation-check", shared: false });
    expect(await getPeerSharedThread(dana.db, "incarnation-check", "earl-host")).toBeTruthy();
    expect(await getPriorSharedThread(dana.db, "incarnation-check", "earl-host")).toBeUndefined();
    expect(await getPeerSharedThread(dana.db, "incarnation-check", "earl-host")).toEqual(activeDanaShare);

    const staleRemoteRes = await earl.manager.callRpc<{ ok: boolean; shared: boolean }>(
      "dana-desktop",
      "bus.thread.share",
      {
        action: "unshare",
        thread: "incarnation-check",
        originNode: "earl-host",
        originThreadId: activeDanaShare!.remoteThreadId,
        expectedRemoteThreadId: "th_stale_remote",
      },
    );
    expect(staleRemoteRes).toEqual({ ok: true, thread: "incarnation-check", shared: false });
    expect(await getPeerSharedThread(dana.db, "incarnation-check", "earl-host")).toBeTruthy();
    expect(await getPriorSharedThread(dana.db, "incarnation-check", "earl-host")).toBeUndefined();

    // 2. Generation-fenced callRpcForGeneration refuses without sending when generation is stale.
    const currentGen = earl.manager.currentLinkGeneration("dana-desktop")!;
    await expect(
      earl.manager.callRpcForGeneration("dana-desktop", currentGen + 1, "bus.thread.share", {
        action: "unshare",
        thread: "incarnation-check",
        originNode: "earl-host",
      }),
    ).rejects.toMatchObject({ code: "link_generation_mismatch", status: 409 });
    expect(await getPeerSharedThread(dana.db, "incarnation-check", "earl-host")).toBeTruthy();

    // 3. Late tombstone inserted before commitFencedPeerThreadShare fails closed atomically
    //    (returns { ok: false, reason: "thread_unshared" }, and shareThread fails 409 share_revoked).
    const atomicRow = await earl.db.execute({
      sql: "SELECT thread_id FROM threads WHERE name = 'atomic-tomb' LIMIT 1",
    });
    const atomicThreadId = String(atomicRow.rows[0]!.thread_id);
    await earl.db.execute({
      sql: `INSERT INTO peer_shared_threads (thread_name, node_name, thread_id, remote_thread_id, unshared_at, created_at)
            VALUES ('atomic-tomb', 'dana-desktop', ?, NULL, ?, ?)`,
      args: [atomicThreadId, Date.now(), Date.now()],
    });
    const atomicCommit = await commitFencedPeerThreadShare(earl.db, {
      node: "dana-desktop",
      threadName: "atomic-tomb",
      expectedGeneration: currentGen,
      expectedLocalThreadId: atomicThreadId,
      remoteThreadId: "th_dana_atomic",
      expectedLinkMode: "talk",
    });
    expect(atomicCommit).toEqual({ ok: false, reason: "thread_unshared" });
    expect(await getPeerSharedThread(earl.db, "atomic-tomb", "dana-desktop")).toBeUndefined();
    expect(await getPeerGrant(earl.db, "dana-desktop", "thread", "atomic-tomb")).toBeUndefined();

    // Also verify shareThread failing its post-RPC atomic commit throws 409 share_revoked and cleans up Dana.
    await earl.commands.submit(COMMAND_KINDS.threadCreate, { name: "atomic-race" }, humanCaller("Earl"));
    const raceRow = await earl.db.execute({
      sql: "SELECT thread_id FROM threads WHERE name = 'atomic-race' LIMIT 1",
    });
    const raceThreadId = String(raceRow.rows[0]!.thread_id);
    const origCallRpc = earl.manager.callRpc.bind(earl.manager);
    earl.manager.callRpc = (async <T = unknown>(
      node: string,
      method: string,
      params: unknown,
      timeoutMsOrOpts?: number | { timeoutMs?: number; expectedGeneration?: number },
    ): Promise<T> => {
      const p = params && typeof params === "object" ? (params as Record<string, unknown>) : undefined;
      const res = await origCallRpc(node, method, params, timeoutMsOrOpts);
      if (method === "bus.thread.share" && p?.action === "share" && p.thread === "atomic-race") {
        await earl.db.execute({
          sql: `INSERT INTO peer_shared_threads (thread_name, node_name, thread_id, remote_thread_id, unshared_at, created_at)
                VALUES ('atomic-race', 'dana-desktop', ?, NULL, ?, ?)`,
          args: [raceThreadId, Date.now(), Date.now()],
        });
      }
      return res as T;
    }) as typeof earl.manager.callRpc;

    await expect(earl.bridge.shareThread("dana-desktop", "atomic-race", "Earl")).rejects.toMatchObject({
      code: "share_revoked",
      status: 409,
    });
    expect(await getPeerSharedThread(earl.db, "atomic-race", "dana-desktop")).toBeUndefined();
    expect(await getPeerSharedThread(dana.db, "atomic-race", "earl-host")).toBeUndefined();
    expect(await getPeerGrant(dana.db, "earl-host", "thread", "atomic-race")).toBeUndefined();
  });

  it("exports all dialer agents immediately and treats retired grant routes as unavailable without altering visibility", async () => {
    const earl = await createTalkNode("earl", "Earl");
    const milan = await createTalkNode("milan", "Milan");
    await seedLocalAgent(milan.db, milan.bus, { agentId: "a_milan_shared", name: "claude-shared", sessionId: "s_milan_shared" });
    await seedLocalAgent(milan.db, milan.bus, { agentId: "a_milan_private", name: "claude-private", sessionId: "s_milan_private" });
    const invitation = await earl.manager.createInvite({ mode: "talk", expiresInMs: 60_000 });
    expect((await jsonRequest(milan, "POST", "/api/v1/links/accept", { inviteCode: invitation.inviteCode })).status).toBe(201);
    await waitFor(async () => {
      const members = await canonicalMembers(earl.db);
      return ["claude-shared@milan", "claude-private@milan"].every(name => members.some(member => member.name === name && member.presence === "online"));
    });
    expect((await getPeerLink(earl.db, "milan"))?.approvalState).toBe("approved");
    for (const [method, path, body] of [
      ["GET", "/api/v1/links/earl/grants", undefined],
      ["POST", "/api/v1/links/earl/grants", { subjectKind: "agent", subjectId: "a_milan_shared" }],
      ["DELETE", "/api/v1/links/earl/grants/agent/a_milan_shared", undefined],
      ["DELETE", "/api/v1/links/earl/grants", undefined],
    ] as const) {
      expect((await jsonRequest(milan, method, path, body)).status).toBe(404);
    }
    expect(await listPeerGrants(milan.db, "earl")).toHaveLength(0);
    const members = await canonicalMembers(earl.db);
    expect(members.some(member => member.name === "claude-private@milan")).toBe(true);
  });

  it("auto-disambiguates colliding peer labels without overwriting, rejects duplicate nodeId 409, exchanges DMs, and renames live links", async () => {
    const earl = await createTalkNode("earl", "Earl");
    const sameAsEarl = await createTalkNode("earl", "EarlAlt");
    const milan1 = await createTalkNode("milan", "Milan1");
    const milan2 = await createTalkNode("milan", "Milan2");

    await seedLocalAgent(earl.db, earl.bus, {
      agentId: "a_earl_1",
      name: "host-agent",
      sessionId: "s_earl_1",
    });
    await seedLocalAgent(sameAsEarl.db, sameAsEarl.bus, {
      agentId: "a_same_earl_1",
      name: "alt-agent",
      sessionId: "s_same_earl_1",
    });
    await seedLocalAgent(milan1.db, milan1.bus, {
      agentId: "a_milan1_1",
      name: "claude",
      sessionId: "s_milan1_1",
    });
    await seedLocalAgent(milan2.db, milan2.bus, {
      agentId: "a_milan2_1",
      name: "claude",
      sessionId: "s_milan2_1",
    });

    // 1. Peer whose wire name matches localNodeName (different localNodeId) auto-disambiguates to `earl-2` on both sides.
    const invSelfName = await jsonRequest(earl, "POST", "/api/v1/links/invites", {
      mode: "talk",
      expiresInMs: 60_000,
    });
    expect(invSelfName.status).toBe(201);
    const invSelfNameCode = (invSelfName.body as { inviteCode: string }).inviteCode;

    const selfNameAccept = await jsonRequest(sameAsEarl, "POST", "/api/v1/links/accept", {
      inviteCode: invSelfNameCode,
    });
    expect(selfNameAccept.status).toBe(201);
    expect(selfNameAccept.body).toMatchObject({
      link: {
        node: "earl-2",
        wireNodeName: "earl",
        remoteNodeId: earl.manager.localNodeId,
      },
    });
    await waitFor(async () =>
      (await earl.manager.listLinks()).some(
        (l) => l.node === "earl-2" && l.wireNodeName === "earl" && l.status === "connected",
      ),
    );
    expect((await jsonRequest(earl, "POST", "/api/v1/links/earl-2/approve")).status).toBe(200);
    await waitFor(async () =>
      (await canonicalMembers(earl.db)).some(
        (m) => m.name === "alt-agent@earl-2" && m.presence === "online",
      ),
    );

    // 2. First `milan` consumes wildcard invite -> gets local label `milan`.
    const invMilan1 = await jsonRequest(earl, "POST", "/api/v1/links/invites", {
      mode: "talk",
      expiresInMs: 60_000,
    });
    expect(invMilan1.status).toBe(201);
    const invMilan1Code = (invMilan1.body as { inviteCode: string }).inviteCode;
    const invMilan1Token = (invMilan1.body as { token: string }).token;

    const milan1Accept = await jsonRequest(milan1, "POST", "/api/v1/links/accept", {
      inviteCode: invMilan1Code,
    });
    expect(milan1Accept.status).toBe(201);
    await waitFor(async () =>
      (await earl.manager.listLinks()).some((l) => l.node === "milan" && l.status === "connected"),
    );
    expect((await jsonRequest(earl, "POST", "/api/v1/links/milan/approve")).status).toBe(200);

    // 3. Explicit POST /api/v1/links duplicate node name (without label) STILL fails 409 node_name_conflict.
    const dupAdd = await jsonRequest(milan1, "POST", "/api/v1/links", {
      node: "earl",
      url: "http://127.0.0.1:49999",
      token: "nxlink_duplicate_test_token_123456",
      mode: "talk",
    });
    expect(dupAdd.status).toBe(409);
    expect(dupAdd.body).toMatchObject({
      error: {
        code: "node_name_conflict",
        suggestedAlias: "earl-2",
      },
    });

    // 4. Same nodeId (milan1) trying to accept a second invite is STILL rejected 409 node_id_conflict,
    //    and raw WS upgrade with milan1's nodeId is refused 409 leaving the invite unconsumed.
    const inv2 = await jsonRequest(earl, "POST", "/api/v1/links/invites", {
      mode: "talk",
      expiresInMs: 60_000,
    });
    expect(inv2.status).toBe(201);
    const inv2Code = (inv2.body as { inviteCode: string }).inviteCode;
    const inv2Token = (inv2.body as { token: string }).token;
    const inv2Id = (inv2.body as { invite: { inviteId: string } }).invite.inviteId;

    const dupIdAccept = await jsonRequest(milan1, "POST", "/api/v1/links/accept", {
      inviteCode: inv2Code,
    });
    expect(dupIdAccept.status).toBe(409);
    expect(dupIdAccept.body).toMatchObject({ error: { code: "node_id_conflict" } });

    const wsDupIdStatus = await new Promise<number>((resolve, reject) => {
      const ws = new WebSocket(`${earl.url.replace(/^http:/, "ws:")}${PEER_WS_PATH}`, {
        headers: {
          authorization: `Bearer ${inv2Token}`,
          "x-nexus-link-protocol": "2",
          "x-nexus-peer-node": milan1.manager.localNodeName,
          "x-nexus-peer-node-id": milan1.manager.localNodeId,
        },
      });
      ws.once("unexpected-response", (_req, res) => {
        resolve(res.statusCode ?? 0);
        ws.close();
      });
      ws.once("open", () => {
        ws.close();
        reject(new Error("expected duplicate nodeId upgrade to fail"));
      });
      ws.once("error", () => {});
    });
    expect(wsDupIdStatus).toBe(409);
    expect((await earl.manager.listInvites()).find((i) => i.inviteId === inv2Id)?.status).toBe("active");

    // 5. Second distinct peer ALSO named `milan` (milan2) consumes inv2 -> auto-disambiguates to `milan-2`,
    //    completes handshake, exports `claude@milan-2`, exchanges DMs, and NEVER overwrites milan1!
    const milan2Accept = await jsonRequest(milan2, "POST", "/api/v1/links/accept", {
      inviteCode: inv2Code,
    });
    expect(milan2Accept.status).toBe(201);
    await waitFor(async () =>
      (await earl.manager.listLinks()).some(
        (l) => l.node === "milan-2" && l.wireNodeName === "milan" && l.status === "connected",
      ),
    );
    expect((await jsonRequest(earl, "POST", "/api/v1/links/milan-2/approve")).status).toBe(200);

    await waitFor(async () => {
      const members = await canonicalMembers(earl.db);
      return (
        members.some((m) => m.name === "claude@milan" && m.presence === "online") &&
        members.some((m) => m.name === "claude@milan-2" && m.presence === "online")
      );
    });

    // Verify milan #1's link & tokenHash were never overwritten.
    const milan1Link = (await listPeerLinkSecrets(earl.db)).find((l) => l.node === "milan");
    expect(milan1Link?.tokenHash).toBe(hashPeerToken(invMilan1Token));
    expect(milan1Link?.remoteNodeId).toBe(milan1.manager.localNodeId);
    expect(await listPeerGrants(earl.db, "milan")).toHaveLength(0);

    // Send DMs from earl -> claude@milan-2 AND from milan2 -> host-agent@earl!
    const dmOutRes = await earl.dispatch(
      new Request("http://127.0.0.1/api/v1/messages", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          to: { verb: "dm", name: "claude@milan-2" },
          body: "hello second milan",
        }),
      }),
    );
    expect(dmOutRes.status).toBe(201);
    expect(
      (await milan2.db.execute("SELECT from_name, body FROM bus_messages WHERE body = 'hello second milan'")).rows,
    ).toHaveLength(1);

    const dmBackRes = await milan2.dispatch(
      new Request("http://127.0.0.1/api/v1/messages", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          to: { verb: "dm", name: "host-agent@earl" },
          body: "reply from second milan",
        }),
      }),
    );
    expect(dmBackRes.status).toBe(201);
    const earlInbound = (
      await earl.db.execute("SELECT from_name, body FROM bus_messages WHERE body = 'reply from second milan'")
    ).rows;
    expect(earlInbound).toHaveLength(1);
    expect(String(earlInbound[0]?.from_name)).toMatch(/@milan-2$/);

    // 6. Rename `milan-2` -> `milan-laptop` live, verify colliding rename returns 409,
    //    and verify members + DMs immediately work under `milan-laptop`.
    const collideRename = await jsonRequest(earl, "POST", "/api/v1/links/milan-2/rename", {
      label: "milan",
    });
    expect(collideRename.status).toBe(409);

    const renameRes = await jsonRequest(earl, "POST", "/api/v1/links/milan-2/rename", {
      label: "milan-laptop",
    });
    expect(renameRes.status).toBe(200);
    expect(renameRes.body).toMatchObject({
      ok: true,
      link: {
        node: "milan-laptop",
        wireNodeName: "milan",
        remoteNodeId: milan2.manager.localNodeId,
        status: "connected",
      },
    });
    expect(
      (await canonicalMembers(earl.db)).some(
        (m) => m.name === "claude@milan-laptop" && m.presence === "online",
      ),
    ).toBe(true);

    const dmAfterRename = await earl.dispatch(
      new Request("http://127.0.0.1/api/v1/messages", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          to: { verb: "dm", name: "claude@milan-laptop" },
          body: "hello milan-laptop",
        }),
      }),
    );
    expect(dmAfterRename.status).toBe(201);
    expect(
      (await milan2.db.execute("SELECT body FROM bus_messages WHERE body = 'hello milan-laptop'")).rows,
    ).toHaveLength(1);
  });

  it("interleaving control: concurrent accept auto-disambiguates without overwrite, while explicit add/create keep 409", async () => {
    const hostA = await createTalkNode("earl", "EarlA");
    const hostB = await createTalkNode("earl", "EarlB");
    await seedLocalAgent(hostA.db, hostA.bus, {
      agentId: "a_hostA_1",
      name: "alpha",
      sessionId: "s_hostA_1",
    });

    const invA = await jsonRequest(hostA, "POST", "/api/v1/links/invites", {
      mode: "talk",
      expiresInMs: 60_000,
    });
    const invB = await jsonRequest(hostB, "POST", "/api/v1/links/invites", {
      mode: "talk",
      expiresInMs: 60_000,
    });
    expect(invA.status).toBe(201);
    expect(invB.status).toBe(201);
    const codeA = (invA.body as { inviteCode: string }).inviteCode;
    const tokenA = (invA.body as { token: string }).token;
    const codeB = (invB.body as { inviteCode: string }).inviteCode;
    const tokenB = (invB.body as { token: string }).token;

    // 1. Outbound accept interleaving across two distinct peers with colliding wire name "earl":
    //    serialized write transactions auto-disambiguate (`earl` and `earl-2`) without overwriting either!
    const rawFolder = await mkdtemp(join(tmpdir(), "nexus-talk-race-milan-"));
    const rawDb = await createGatewayStore({ url: pathToFileURL(join(rawFolder, "race.sqlite")).href });
    const bus = new GatewayChangeBus();
    let heldWrites = 0;
    let releaseBarrier!: () => void;
    const barrier = new Promise<void>((resolve) => {
      releaseBarrier = resolve;
    });
    let interceptActive = true;
    const racedDb = new Proxy(rawDb, {
      get(target, prop, receiver) {
        if (prop === "transaction") {
          return async (mode?: "write" | "read" | "deferred") => {
            if (interceptActive && mode === "write") {
              heldWrites += 1;
              if (heldWrites === 2) {
                releaseBarrier();
              }
              await barrier;
            }
            return target.transaction(mode);
          };
        }
        const value = Reflect.get(target, prop, receiver);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });
    const raceManager = new PeerLinkManager({
      db: () => racedDb,
      changeBus: bus,
      localNodeName: "milan",
      nexusHome: rawFolder,
      machineIdReader: () => `test-machine-${rawFolder}`,
      localOwnerName: () => "Milan",
      allowTalkMode: true,
    });

    try {
      const [resA, resB] = await Promise.allSettled([
        raceManager.acceptInvite({ inviteCode: codeA }),
        raceManager.acceptInvite({ inviteCode: codeB }),
      ]);
      interceptActive = false;

      expect(resA.status).toBe("fulfilled");
      expect(resB.status).toBe("fulfilled");
      const linkA = (resA as PromiseFulfilledResult<{ link: Awaited<ReturnType<PeerLinkManager["acceptInvite"]>>["link"] }>).value.link;
      const linkB = (resB as PromiseFulfilledResult<{ link: Awaited<ReturnType<PeerLinkManager["acceptInvite"]>>["link"] }>).value.link;
      expect(new Set([linkA.node, linkB.node])).toEqual(new Set(["earl", "earl-2"]));
      expect(linkA.wireNodeName).toBe("earl");
      expect(linkB.wireNodeName).toBe("earl");

      const earlRow = linkA.node === "earl" ? linkA : linkB;
      const earlWinnerIsA = linkA.node === "earl";
      const winnerUrl = earlWinnerIsA ? hostA.url : hostB.url;
      const winnerToken = earlWinnerIsA ? tokenA : tokenB;
      expect(earlRow.generation).toBe(1);
      expect(earlRow.url).toBe(winnerUrl);

      const secretsBefore = await listPeerLinkSecrets(rawDb);
      expect(secretsBefore).toHaveLength(2);
      expect(secretsBefore.find((s) => s.node === "earl")).toMatchObject({
        node: "earl",
        wireNodeName: "earl",
        url: winnerUrl,
        generation: 1,
        tokenHash: hashPeerToken(winnerToken),
        tokenSecret: winnerToken,
      });

      // Preserve historical nonmessaging session policy and immutable thread mapping across a conflicting add.
      await upsertPeerGrant(rawDb, {
        node: "earl",
        subjectKind: "agent",
        subjectId: "a_winner_only",
        capabilities: ["dm", "session.read"],
      });
      await rawDb.execute({
        sql: `INSERT INTO peer_shared_threads (thread_name, node_name, thread_id, remote_thread_id, unshared_at, created_at)
              VALUES (?, ?, ?, NULL, NULL, ?)`,
        args: ["winner-thread", "earl", "th_winner_1", Date.now()],
      });

      await expect(
        raceManager.addOutboundLink("earl", "http://127.0.0.1:49998", "nxlink_impostor_overwrite_123456", "talk"),
      ).rejects.toMatchObject({
        code: "node_name_conflict",
        status: 409,
        extra: { suggestedAlias: "earl-3" },
      });

      const secretsAfter = await listPeerLinkSecrets(rawDb);
      expect(secretsAfter).toEqual(secretsBefore);
      expect(await listPeerGrants(rawDb, "earl")).toHaveLength(1);
      expect(await getPeerGrant(rawDb, "earl", "agent", "a_winner_only")).toMatchObject({
        subjectId: "a_winner_only",
        revokedAt: undefined,
      });
      expect(await getPeerSharedThread(rawDb, "winner-thread", "earl")).toMatchObject({
        threadId: "th_winner_1",
      });

      // 2. Concurrent createInboundLink race on a fresh name: one wins, one gets 409.
      heldWrites = 0;
      let releaseInbound!: () => void;
      const inboundBarrier = new Promise<void>((resolve) => {
        releaseInbound = resolve;
      });
      const inboundRacedDb = new Proxy(rawDb, {
        get(target, prop, receiver) {
          if (prop === "transaction") {
            return async (mode?: "write" | "read" | "deferred") => {
              if (mode === "write") {
                heldWrites += 1;
                if (heldWrites === 2) {
                  releaseInbound();
                }
                await inboundBarrier;
              }
              return target.transaction(mode);
            };
          }
          const value = Reflect.get(target, prop, receiver);
          return typeof value === "function" ? value.bind(target) : value;
        },
      });
      const inboundRaceManager = new PeerLinkManager({
        db: () => inboundRacedDb,
        changeBus: bus,
        localNodeName: "milan",
        nexusHome: rawFolder,
        machineIdReader: () => `test-machine-${rawFolder}`,
        localOwnerName: () => "Milan",
        allowTalkMode: true,
      });
      const [inA, inB] = await Promise.allSettled([
        inboundRaceManager.createInboundLink("peer-in", "nxlink_inbound_winner_a_123456", "talk"),
        inboundRaceManager.createInboundLink("peer-in", "nxlink_inbound_loser_b_123456", "talk"),
      ]);
      await inboundRaceManager.stop();
      const inWon = [inA, inB].filter((r) => r.status === "fulfilled");
      const inLost = [inA, inB].filter((r): r is PromiseRejectedResult => r.status === "rejected");
      expect(inWon).toHaveLength(1);
      expect(inLost).toHaveLength(1);
      expect(inLost[0]!.reason).toMatchObject({
        code: "node_name_conflict",
        status: 409,
        extra: { conflictingNode: "peer-in", reason: "existing_link", suggestedAlias: "peer-in-2" },
      });
      const persistedInbound = await getPeerLink(rawDb, "peer-in");
      expect(persistedInbound?.generation).toBe(1);

      // 3. Concurrent consumeInboundPeerInvite claiming the same wire name across two wildcard invites:
      //    one claims `claim-race` and the second auto-disambiguates to `claim-race-2` without overwriting!
      await seedLocalAgent(rawDb, bus, {
        agentId: "a_local_1",
        name: "local-agent",
        sessionId: "s_local_1",
      });
      const inv1 = await createPeerInvite(rawDb, {
        node: "*",
        mode: "talk",
        grants: [{ subjectKind: "agent", subjectId: "a_local_1", capabilities: ["dm"] }],
      });
      const inv2 = await createPeerInvite(rawDb, {
        node: "*",
        mode: "talk",
        grants: [{ subjectKind: "agent", subjectId: "a_local_1", capabilities: ["dm", "session.read"] }],
      });
      const [c1, c2] = await Promise.all([
        consumeInboundPeerInvite(rawDb, inv1.token, "claim-race", Date.now(), "milan", {
          claimedNodeId: "44444444-4444-4444-8444-444444444444",
        }),
        consumeInboundPeerInvite(rawDb, inv2.token, "claim-race", Date.now(), "milan", {
          claimedNodeId: "55555555-5555-4555-8555-555555555555",
        }),
      ]);
      expect(c1).toBeTruthy();
      expect(c2).toBeTruthy();
      expect(new Set([c1!.node, c2!.node])).toEqual(new Set(["claim-race", "claim-race-2"]));
      expect(c1!.wireNodeName).toBe("claim-race");
      expect(c2!.wireNodeName).toBe("claim-race");

      const firstClaimNode = c1!.node;
      const secondClaimNode = c2!.node;
      // Historical invite metadata does not install peer grants or hide roster entries.
      expect(await listPeerGrants(rawDb, firstClaimNode)).toHaveLength(0);
      expect(await listPeerGrants(rawDb, secondClaimNode)).toHaveLength(0);
      expect((await getPeerLink(rawDb, firstClaimNode))?.approvalState).toBe("approved");
      expect((await getPeerLink(rawDb, secondClaimNode))?.approvalState).toBe("approved");
      const invitesAfter = await listPeerInvites(rawDb);
      expect(invitesAfter.find((i) => i.inviteId === inv1.invite.inviteId)?.consumedAt).toBeDefined();
      expect(invitesAfter.find((i) => i.inviteId === inv2.invite.inviteId)?.consumedAt).toBeDefined();
    } finally {
      await raceManager.stop();
      rawDb.close();
      await rm(rawFolder, { recursive: true, force: true });
    }
  });
});

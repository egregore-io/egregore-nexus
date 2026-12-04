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
  revokePeerGrant,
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
  const dispatch = makeDispatch({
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
  });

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

describe("Talk-only teammate link (preview, host-only approval, terminal boundary, sanitized HITL, grants, DMs & threads)", () => {
  it("supports invite preview, enforces host-only approval direction (blocking invitee self-approval and forged frames), and filters roster by grant", async () => {
    const earl = await createTalkNode("earl-host", "Earl");
    const dana = await createTalkNode("dana-desktop", "Dana");
    const eve = await createTalkNode("eve-laptop", "Eve");

    await seedLocalAgent(earl.db, earl.bus, { agentId: "a_shared", name: "shared-bot", sessionId: "s_shared" });
    await seedLocalAgent(earl.db, earl.bus, { agentId: "a_private", name: "private-bot", sessionId: "s_private" });

    // 1. Malformed invite preview fails with `invite_malformed` (400).
    const malformed = await jsonRequest(dana, "POST", "/api/v1/links/accept/preview", {
      inviteCode: "nxinvite_not-valid-base64",
    });
    expect(malformed.status).toBe(400);
    expect(JSON.stringify(malformed.body)).toContain("invite_malformed");

    // 2. Create Talk-only invite with initial grant for `a_shared` only, and preview BEFORE accepting.
    const createRes = await jsonRequest(earl, "POST", "/api/v1/links/invites", {
      mode: "talk",
      expiresInMs: 60_000,
      grants: [{ subjectKind: "agent", subjectId: "a_shared" }],
    });
    expect(createRes.status).toBe(201);
    const inviteCode = (createRes.body as { inviteCode: string }).inviteCode;
    expect(inviteCode).toMatch(/^nxinvite_/);

    const previewRes = await jsonRequest(dana, "POST", "/api/v1/links/accept/preview", { inviteCode });
    expect(previewRes.status).toBe(200);
    expect(previewRes.body).toMatchObject({
      machine: "earl-host",
      owner: "Earl",
      mode: "talk",
      fingerprint: earl.manager.localFingerprint,
      status: "valid",
    });

    // 3. Dana accepts -> enters `pending` approval state; ZERO agents exported until Earl approves.
    const acceptRes = await jsonRequest(dana, "POST", "/api/v1/links/accept", { inviteCode });
    expect(acceptRes.status).toBe(201);

    await waitFor(async () =>
      (await earl.manager.listLinks()).some(
        (l) => l.node === "dana-desktop" && l.approvalState === "pending" && l.status === "connected",
      ),
    );

    // Previewing the consumed single-use invite reports `invite_used` (409).
    const usedPreview = await jsonRequest(eve, "POST", "/api/v1/links/accept/preview", { inviteCode });
    expect(usedPreview.status).toBe(409);
    expect(JSON.stringify(usedPreview.body)).toContain("invite_used");

    // 4. Invitee CANNOT approve its own outbound link via REST (403) OR via forged wire frames.
    const inviteeApprove = await jsonRequest(dana, "POST", "/api/v1/links/earl-host/approve");
    expect(inviteeApprove.status).toBe(403);

    const danaActive = (dana.manager as unknown as {
      active: Map<string, { ws: { send(data: string): void } }>;
    }).active.get("earl-host");
    expect(danaActive).toBeTruthy();
    danaActive!.ws.send(JSON.stringify({ t: "peer.approval", state: "approved", ownerName: "Dana" }));

    // Earl MUST stay pending and reject the forged frame rather than transitioning to approved.
    await new Promise((r) => setTimeout(r, 120));
    const earlLinkAfterForge = (await earl.manager.listLinks()).find((l) => l.node === "dana-desktop");
    expect(earlLinkAfterForge?.approvalState).toBe("pending");
    expect((await canonicalMembers(dana.db)).filter((m) => m.name.endsWith("@earl-host"))).toHaveLength(0);

    // Wait for Dana to reconnect while still pending; forged `peer.welcome` must ALSO be rejected.
    await waitFor(async () =>
      (await earl.manager.listLinks()).some(
        (l) => l.node === "dana-desktop" && l.approvalState === "pending" && l.status === "connected",
      ),
    );
    const danaActive2 = (dana.manager as unknown as {
      active: Map<string, { ws: { send(data: string): void } }>;
    }).active.get("earl-host");
    danaActive2?.ws.send(
      JSON.stringify({
        t: "peer.welcome",
        version: 1,
        node: "dana-desktop",
        approvalState: "approved",
        capabilities: [],
      }),
    );
    await new Promise((r) => setTimeout(r, 120));
    expect((await earl.manager.listLinks()).find((l) => l.node === "dana-desktop")?.approvalState).toBe("pending");

    await waitFor(async () =>
      (await earl.manager.listLinks()).some(
        (l) => l.node === "dana-desktop" && l.approvalState === "pending" && l.status === "connected",
      ),
    );
    await expect(
      dana.manager.callRpc("earl-host", "session.history", {}),
    ).rejects.toMatchObject({ code: "link_pending_approval", status: 403 });

    // 5. Inviter (Earl) approves Dana's link -> Dana receives ONLY `a_shared`.
    const approveRes = await jsonRequest(earl, "POST", "/api/v1/links/dana-desktop/approve");
    expect(approveRes.status).toBe(200);

    await waitFor(async () =>
      (await canonicalMembers(dana.db)).some((m) => m.name === "shared-bot@earl-host" && m.presence === "online"),
    );
    const danaMembers = await canonicalMembers(dana.db);
    expect(danaMembers.some((m) => m.name === "private-bot@earl-host")).toBe(false);

    // 6. Separate invite for Eve -> Earl refuses -> Eve sees `refused` and preview reports `invite_refused` (403).
    const eveInvite = await earl.manager.createInvite({ node: "eve-laptop", mode: "talk", expiresInMs: 60_000 });
    await eve.manager.acceptInvite({ inviteCode: eveInvite.inviteCode });
    await waitFor(async () =>
      (await earl.manager.listLinks()).some((l) => l.node === "eve-laptop" && l.approvalState === "pending"),
    );
    const refuseRes = await jsonRequest(earl, "POST", "/api/v1/links/eve-laptop/refuse");
    expect(refuseRes.status).toBe(200);
    await waitFor(async () =>
      (await eve.manager.listLinks()).some((l) => l.node === "earl-host" && l.approvalState === "refused"),
    );
    const refusedPreview = await jsonRequest(eve, "POST", "/api/v1/links/accept/preview", {
      inviteCode: eveInvite.inviteCode,
    });
    expect(refusedPreview.status).toBe(403);
    expect(JSON.stringify(refusedPreview.body)).toContain("invite_refused");
  });

  it("blocks raw terminal streams/recordings on Talk (keeping Owner separate), enforces Owner-only HITL, serves real sanitized hitl-status without false idle, and aborts streams on revoke-all", async () => {
    const earl = await createTalkNode("earl-host", "Earl");
    const dana = await createTalkNode("dana-desktop", "Dana");
    const ownerLaptop = await createTalkNode("earl-laptop", "Earl");
    await seedLocalAgent(earl.db, earl.bus, { agentId: "a_shared", name: "shared-bot", sessionId: "s_shared" });
    await seedLocalAgent(earl.db, earl.bus, { agentId: "a_private", name: "private-bot", sessionId: "s_private" });

    // Connect Talk peer Dana with grant on `a_shared` only.
    const inv = await earl.manager.createInvite({
      node: "dana-desktop",
      mode: "talk",
      grants: [{ subjectKind: "agent", subjectId: "a_shared" }],
    });
    await dana.manager.acceptInvite({ inviteCode: inv.inviteCode });
    await waitFor(async () =>
      (await earl.manager.listLinks()).some((l) => l.node === "dana-desktop" && l.status === "connected"),
    );
    await earl.manager.approveLink("dana-desktop");
    await waitFor(async () =>
      (await canonicalMembers(dana.db)).some((m) => m.name === "shared-bot@earl-host" && m.presence === "online"),
    );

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

    // 7. Revoke-all immediately aborts open SSE stream, clears `inUse`, empties Dana's roster, and keeps link intact.
    const revokeAllRes = await jsonRequest(earl, "DELETE", "/api/v1/links/dana-desktop/grants");
    expect(revokeAllRes.status).toBe(200);
    expect((revokeAllRes.body as { revokedCount: number }).revokedCount).toBe(1);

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
      (await canonicalMembers(dana.db)).filter((m) => m.name.endsWith("@earl-host")).length === 0,
    );
    expect((await earl.manager.listLinks()).some((l) => l.node === "dana-desktop")).toBe(true);
  });

  it("enforces per-agent DM grants, denies Talk inbound thread share/unshare/rebind mutations on host, and reconciles offline thread grants on reconnect", async () => {
    const earl = await createTalkNode("earl-host", "Earl");
    const dana = await createTalkNode("dana-desktop", "Dana");
    await seedLocalAgent(earl.db, earl.bus, { agentId: "a_shared", name: "shared-bot", sessionId: "s_shared" });
    await seedLocalAgent(earl.db, earl.bus, { agentId: "a_private", name: "private-bot", sessionId: "s_private" });
    await earl.commands.submit(COMMAND_KINDS.threadCreate, { name: "ops" }, humanCaller("Earl"));
    await earl.commands.submit(COMMAND_KINDS.threadCreate, { name: "offline-ops" }, humanCaller("Earl"));

    const inv = await earl.manager.createInvite({
      node: "dana-desktop",
      mode: "talk",
      grants: [
        { subjectKind: "agent", subjectId: "a_shared" },
        { subjectKind: "thread", subjectId: "ops" },
      ],
    });
    await dana.manager.acceptInvite({ inviteCode: inv.inviteCode });
    await waitFor(async () =>
      (await earl.manager.listLinks()).some((l) => l.node === "dana-desktop" && l.status === "connected"),
    );
    await earl.manager.approveLink("dana-desktop");
    await waitFor(async () =>
      (await canonicalMembers(dana.db)).some((m) => m.name === "shared-bot@earl-host" && m.presence === "online"),
    );
    await waitFor(async () => {
      const res = await dana.db.execute("SELECT 1 FROM threads WHERE name = 'ops' LIMIT 1");
      return res.rows.length === 1;
    });

    // 1. Exact per-agent DM grant succeeds (`a_shared`), ungranted `a_private` and local operator refuse 403.
    const okDm = await jsonRequest(dana, "POST", "/api/v1/messages", {
      to: { verb: "dm", agentId: "a_shared", name: "shared-bot@earl-host" },
      body: "hi shared-bot",
    });
    expect(okDm.status).toBe(201);
    const dmRows = await earl.db.execute("SELECT from_name, to_agent_id FROM bus_messages WHERE kind = 'dm'");
    expect(dmRows.rows).toHaveLength(1);
    expect(String(dmRows.rows[0]!.to_agent_id)).toBe("a_shared");

    expect(
      (
        await jsonRequest(dana, "POST", "/api/v1/messages", {
          to: { verb: "dm", name: "private-bot@earl-host" },
          body: "sneaky dm",
        })
      ).status,
    ).toBe(403);
    expect(
      (
        await jsonRequest(dana, "POST", "/api/v1/messages", {
          to: { verb: "dm", name: "Earl@earl-host" },
          body: "ungranted operator dm",
        })
      ).status,
    ).toBe(403);

    // 2. Talk peer CANNOT mutate host thread consent — neither ungranted share, nor rebind of
    //    granted `#ops`, nor unshare of host's `#ops`, nor `bus.thread.member`!
    const hostShareBefore = (await earl.bridge.listSharedThreads("dana-desktop")).threads.find(
      (t) => t.threadName === "ops",
    );
    expect(hostShareBefore?.remoteThreadId).toBeTruthy();

    await expect(
      dana.manager.callRpc("earl-host", "bus.thread.share", {
        action: "share",
        thread: "unapproved-thread",
        originNode: "dana-desktop",
        originThreadId: "th_dana_fake",
      }),
    ).rejects.toMatchObject({ code: "forbidden", status: 403 });

    await expect(
      dana.manager.callRpc("earl-host", "bus.thread.share", {
        action: "share",
        thread: "ops",
        originNode: "dana-desktop",
        originThreadId: "th_dana_hijack_rebind",
      }),
    ).rejects.toMatchObject({ code: "forbidden", status: 403 });

    await expect(
      dana.manager.callRpc("earl-host", "bus.thread.share", {
        action: "unshare",
        thread: "ops",
        originNode: "dana-desktop",
      }),
    ).rejects.toMatchObject({ code: "forbidden", status: 403 });

    await expect(
      dana.manager.callRpc("earl-host", "bus.thread.member", {
        action: "add",
        thread: "ops",
        member: "private-bot",
        originNode: "dana-desktop",
        originThreadId: "th_dana_1",
      }),
    ).rejects.toMatchObject({ code: "forbidden", status: 403 });

    // Host's `#ops` share binding is completely unchanged.
    const hostShareAfter = (await earl.bridge.listSharedThreads("dana-desktop")).threads.find(
      (t) => t.threadName === "ops",
    );
    expect(hostShareAfter?.remoteThreadId).toBe(hostShareBefore?.remoteThreadId);

    // 3. Dana posts in granted `#ops` -> mirrors to Earl; revoking `#ops` blocks further posts (403).
    const postRes = await jsonRequest(dana, "POST", "/api/v1/messages", {
      to: { verb: "post", thread: "ops" },
      body: "hello from Dana",
    });
    expect(postRes.status).toBe(201);
    const earlOps = await canonicalThreadHistory(earl.db, "ops", { limit: 20 });
    expect(earlOps.rows).toHaveLength(1);
    expect(earlOps.rows[0]!.body).toBe("hello from Dana");

    expect(await earl.manager.revokePeerAccess("dana-desktop", "thread", "ops")).toBe(true);
    await waitFor(async () => (await dana.bridge.listSharedThreads("earl-host")).threads.length === 0);

    // 4. Offline thread grant reconciles automatically on reconnect!
    const danaActive = (dana.manager as unknown as {
      active: Map<string, { ws: { close(code?: number, reason?: string): void } }>;
    }).active.get("earl-host");
    danaActive?.ws.close(1012, "simulated disconnect");
    await waitFor(async () => !earl.manager.isPeerConnected("dana-desktop"));

    // Grant `#offline-ops` on Earl while Dana is disconnected.
    const grantOffline = await jsonRequest(earl, "POST", "/api/v1/links/dana-desktop/grants", {
      subjectKind: "thread",
      subjectId: "offline-ops",
    });
    expect(grantOffline.status).toBe(201);

    // Dana reconnects -> `#offline-ops` reconciles automatically and mirrors posts to Earl!
    await waitFor(async () => {
      const res = await dana.db.execute("SELECT 1 FROM threads WHERE name = 'offline-ops' LIMIT 1");
      return res.rows.length === 1;
    });
    const postReconciled = await jsonRequest(dana, "POST", "/api/v1/messages", {
      to: { verb: "post", thread: "offline-ops" },
      body: "reconciled after reconnect",
    });
    expect(postReconciled.status).toBe(201);
    const earlOfflineOps = await canonicalThreadHistory(earl.db, "offline-ops", { limit: 20 });
    expect(earlOfflineOps.rows).toHaveLength(1);
    expect(earlOfflineOps.rows[0]!.body).toBe("reconciled after reconnect");
  });

  it("pins thread_id on invites and grants so replaced threads never materialize on reconnect, preserves tombstones on offline unshare and revoke-all, and enforces local hitl-status session ACL", async () => {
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

    // (a-1) Invite-time pinned thread_id: replacing a thread before approval blocks materialization on Dana.
    await earl.commands.submit(COMMAND_KINDS.threadCreate, { name: "invite-replaced" }, humanCaller("Earl"));
    await earl.commands.submit(COMMAND_KINDS.threadCreate, { name: "invite-valid" }, humanCaller("Earl"));
    const inv = await earl.manager.createInvite({
      node: "dana-desktop",
      mode: "talk",
      grants: [
        { subjectKind: "thread", subjectId: "invite-replaced" },
        { subjectKind: "thread", subjectId: "invite-valid" },
      ],
    });
    // Replace `invite-replaced` with a new thread_id BEFORE Dana redeems/Earl approves.
    await earl.db.execute({
      sql: "UPDATE threads SET thread_id = 'th_earl_replaced_before_invite' WHERE name = 'invite-replaced'",
    });
    await dana.manager.acceptInvite({ inviteCode: inv.inviteCode });
    await waitFor(async () =>
      (await earl.manager.listLinks()).some((l) => l.node === "dana-desktop" && l.status === "connected"),
    );
    await earl.manager.approveLink("dana-desktop");
    await waitFor(async () => {
      const res = await dana.db.execute("SELECT 1 FROM threads WHERE name = 'invite-valid' LIMIT 1");
      return res.rows.length === 1;
    });
    expect(
      (await dana.db.execute("SELECT 1 FROM threads WHERE name = 'invite-replaced' LIMIT 1")).rows,
    ).toHaveLength(0);

    // (a-2) Offline first-time thread grant replaced with a new thread_id before reconnect does NOT materialize on Dana.
    await earl.commands.submit(COMMAND_KINDS.threadCreate, { name: "offline-replaced" }, humanCaller("Earl"));
    await earl.commands.submit(COMMAND_KINDS.threadCreate, { name: "offline-valid" }, humanCaller("Earl"));

    // Pause Dana's outbound connection deterministically by stopping Dana's manager, then restarting with a fresh manager on the same DB.
    await dana.manager.stop();
    await waitFor(async () => !earl.manager.isPeerConnected("dana-desktop"));

    const grantReplacedRes = await jsonRequest(earl, "POST", "/api/v1/links/dana-desktop/grants", {
      subjectKind: "thread",
      subjectId: "offline-replaced",
    });
    expect(grantReplacedRes.status).toBe(201);
    const grantValidRes = await jsonRequest(earl, "POST", "/api/v1/links/dana-desktop/grants", {
      subjectKind: "thread",
      subjectId: "offline-valid",
    });
    expect(grantValidRes.status).toBe(201);

    // Replace `offline-replaced` on Earl while Dana is still offline.
    await earl.db.execute({
      sql: "UPDATE threads SET thread_id = 'th_earl_replaced_offline' WHERE name = 'offline-replaced'",
    });

    const danaReconnectedManager = new PeerLinkManager({
      db: () => dana.db,
      localNodeName: dana.name,
      localNodeId: dana.manager.localNodeId,
      localOwnerName: () => dana.ownerName,
      publicUrl: dana.url,
      allowTalkMode: true,
      changeBus: dana.bus,
      reconnectInitialMs: 50,
      reconnectMaxMs: 150,
      rosterDebounceMs: 15,
    });
    const danaReconnectedBridge = new PeerBusBridge({
      manager: danaReconnectedManager,
      db: () => dana.db,
      commands: dana.commands,
      changeBus: dana.bus,
      localOperatorName: () => dana.ownerName,
    });
    danaReconnectedBridge.register();
    await danaReconnectedManager.start();
    try {
      await waitFor(async () => {
        const res = await dana.db.execute("SELECT 1 FROM threads WHERE name = 'offline-valid' LIMIT 1");
        return res.rows.length === 1;
      });
      expect(
        (await dana.db.execute("SELECT 1 FROM threads WHERE name = 'offline-replaced' LIMIT 1")).rows,
      ).toHaveLength(0);
      expect(
        (await earl.bridge.listSharedThreads("dana-desktop")).threads.some(
          (t) => t.threadName === "offline-replaced",
        ),
      ).toBe(false);

      // (b) Offline host Unshare revokes the thread grant AND preserves the tombstone so reconnect does NOT re-share.
      await danaReconnectedManager.stop();
      await waitFor(async () => !earl.manager.isPeerConnected("dana-desktop"));

      const offlineUnshare = await jsonRequest(
        earl,
        "DELETE",
        "/api/v1/links/dana-desktop/threads/offline-valid",
      );
      expect(offlineUnshare.status).toBe(200);
      expect(await getPeerGrant(earl.db, "dana-desktop", "thread", "offline-valid")).toBeUndefined();
      const revokedGrants = await listPeerGrants(earl.db, "dana-desktop", { includeRevoked: true });
      expect(
        revokedGrants.find((g) => g.subjectKind === "thread" && g.subjectId === "offline-valid")?.revokedAt,
      ).toBeTruthy();
      expect(await getPriorSharedThread(earl.db, "offline-valid", "dana-desktop")).toBeTruthy();

      // Re-granting the unshared thread name refuses 409 thread_unshared.
      const regrantOffline = await jsonRequest(earl, "POST", "/api/v1/links/dana-desktop/grants", {
        subjectKind: "thread",
        subjectId: "offline-valid",
      });
      expect(regrantOffline.status).toBe(409);

      // Reconnect Dana -> Earl does NOT re-share `offline-valid` and reconciles removal on Dana.
      const danaReconnected2 = new PeerLinkManager({
        db: () => dana.db,
        localNodeName: dana.name,
        localNodeId: dana.manager.localNodeId,
        localOwnerName: () => dana.ownerName,
        publicUrl: dana.url,
        allowTalkMode: true,
        changeBus: dana.bus,
        reconnectInitialMs: 50,
        reconnectMaxMs: 150,
        rosterDebounceMs: 15,
      });
      const danaBridge2 = new PeerBusBridge({
        manager: danaReconnected2,
        db: () => dana.db,
        commands: dana.commands,
        changeBus: dana.bus,
        localOperatorName: () => dana.ownerName,
      });
      danaBridge2.register();
      await danaReconnected2.start();
      try {
        await waitFor(async () =>
          earl.manager.isPeerConnected("dana-desktop") &&
          (await danaBridge2.listSharedThreads("earl-host")).threads.every(
            (t) => t.threadName !== "offline-valid",
          ),
        );
        expect(
          (await earl.bridge.listSharedThreads("dana-desktop")).threads.some(
            (t) => t.threadName === "offline-valid",
          ),
        ).toBe(false);

        // (c) Revoke-all preserves `unshared_at` tombstones on `peer_shared_threads`.
        const revokeAll = await jsonRequest(earl, "DELETE", "/api/v1/links/dana-desktop/grants");
        expect(revokeAll.status).toBe(200);
        expect(await getPriorSharedThread(earl.db, "invite-valid", "dana-desktop")).toBeTruthy();
        expect(await getPriorSharedThread(earl.db, "offline-valid", "dana-desktop")).toBeTruthy();

        const regrantAfterRevokeAll = await jsonRequest(
          earl,
          "POST",
          "/api/v1/links/dana-desktop/grants",
          { subjectKind: "thread", subjectId: "invite-valid" },
        );
        expect(regrantAfterRevokeAll.status).toBe(409);
      } finally {
        await danaReconnected2.stop();
      }
    } finally {
      await danaReconnectedManager.stop();
    }
  });

  it("writes durable tombstones when revoking or unsharing an offline Talk thread grant before first materialization", async () => {
    const earl = await createTalkNode("earl-host", "Earl");
    const dana = await createTalkNode("dana-desktop", "Dana");
    await earl.commands.submit(COMMAND_KINDS.threadCreate, { name: "premat-revoke" }, humanCaller("Earl"));
    await earl.commands.submit(COMMAND_KINDS.threadCreate, { name: "premat-unshare" }, humanCaller("Earl"));
    await earl.commands.submit(COMMAND_KINDS.threadCreate, { name: "premat-revoke-all" }, humanCaller("Earl"));
    await earl.commands.submit(COMMAND_KINDS.threadCreate, { name: "premat-control" }, humanCaller("Earl"));

    const inv = await earl.manager.createInvite({ node: "dana-desktop", mode: "talk" });
    await dana.manager.acceptInvite({ inviteCode: inv.inviteCode });
    await waitFor(async () =>
      (await earl.manager.listLinks()).some((l) => l.node === "dana-desktop" && l.status === "connected"),
    );
    await earl.manager.approveLink("dana-desktop");
    await waitFor(async () =>
      (await dana.manager.listLinks()).some((l) => l.node === "earl-host" && l.approvalState === "approved"),
    );

    // Take Dana offline BEFORE granting any threads so none have materialized on either node yet.
    await dana.manager.stop();
    await waitFor(async () => !earl.manager.isPeerConnected("dana-desktop"));

    expect(
      (
        await jsonRequest(earl, "POST", "/api/v1/links/dana-desktop/grants", {
          subjectKind: "thread",
          subjectId: "premat-revoke",
        })
      ).status,
    ).toBe(201);
    expect(
      (
        await jsonRequest(earl, "POST", "/api/v1/links/dana-desktop/grants", {
          subjectKind: "thread",
          subjectId: "premat-unshare",
        })
      ).status,
    ).toBe(201);

    // Neither thread has any `peer_shared_threads` row prior to revocation/unshare.
    expect(
      (await earl.db.execute("SELECT 1 FROM peer_shared_threads WHERE node_name = 'dana-desktop'")).rows,
    ).toHaveLength(0);

    // Revoke one offline thread grant and unshare the other before materialization.
    expect(
      (await jsonRequest(earl, "DELETE", "/api/v1/links/dana-desktop/grants/thread/premat-revoke")).status,
    ).toBe(200);
    expect(
      (await jsonRequest(earl, "DELETE", "/api/v1/links/dana-desktop/threads/premat-unshare")).status,
    ).toBe(200);

    expect(await getPriorSharedThread(earl.db, "premat-revoke", "dana-desktop")).toBeTruthy();
    expect(await getPriorSharedThread(earl.db, "premat-unshare", "dana-desktop")).toBeTruthy();
    expect(await getPeerGrant(earl.db, "dana-desktop", "thread", "premat-revoke")).toBeUndefined();
    expect(await getPeerGrant(earl.db, "dana-desktop", "thread", "premat-unshare")).toBeUndefined();

    // Re-granting either tombstoned thread refuses 409 thread_unshared.
    const regrantRevoked = await jsonRequest(earl, "POST", "/api/v1/links/dana-desktop/grants", {
      subjectKind: "thread",
      subjectId: "premat-revoke",
    });
    expect(regrantRevoked.status).toBe(409);
    expect(JSON.stringify(regrantRevoked.body)).toContain("thread_unshared");

    const regrantUnshared = await jsonRequest(earl, "POST", "/api/v1/links/dana-desktop/grants", {
      subjectKind: "thread",
      subjectId: "premat-unshare",
    });
    expect(regrantUnshared.status).toBe(409);
    expect(JSON.stringify(regrantUnshared.body)).toContain("thread_unshared");

    // Also verify revoke-all tombstones an offline pre-materialized thread grant, then add a valid control grant.
    expect(
      (
        await jsonRequest(earl, "POST", "/api/v1/links/dana-desktop/grants", {
          subjectKind: "thread",
          subjectId: "premat-revoke-all",
        })
      ).status,
    ).toBe(201);
    expect((await jsonRequest(earl, "DELETE", "/api/v1/links/dana-desktop/grants")).status).toBe(200);
    expect(await getPriorSharedThread(earl.db, "premat-revoke-all", "dana-desktop")).toBeTruthy();
    expect(
      (
        await jsonRequest(earl, "POST", "/api/v1/links/dana-desktop/grants", {
          subjectKind: "thread",
          subjectId: "premat-revoke-all",
        })
      ).status,
    ).toBe(409);

    expect(
      (
        await jsonRequest(earl, "POST", "/api/v1/links/dana-desktop/grants", {
          subjectKind: "thread",
          subjectId: "premat-control",
        })
      ).status,
    ).toBe(201);

    // Reconnect Dana -> only `premat-control` materializes; none of the tombstoned grants materialize.
    const danaReconnected = new PeerLinkManager({
      db: () => dana.db,
      localNodeName: dana.name,
      localNodeId: dana.manager.localNodeId,
      localOwnerName: () => dana.ownerName,
      publicUrl: dana.url,
      allowTalkMode: true,
      changeBus: dana.bus,
      reconnectInitialMs: 50,
      reconnectMaxMs: 150,
      rosterDebounceMs: 15,
    });
    const danaReconnectedBridge = new PeerBusBridge({
      manager: danaReconnected,
      db: () => dana.db,
      commands: dana.commands,
      changeBus: dana.bus,
      localOperatorName: () => dana.ownerName,
    });
    danaReconnectedBridge.register();
    await danaReconnected.start();
    try {
      await waitFor(async () => {
        const res = await dana.db.execute("SELECT 1 FROM threads WHERE name = 'premat-control' LIMIT 1");
        return res.rows.length === 1;
      });
      for (const blocked of ["premat-revoke", "premat-unshare", "premat-revoke-all"]) {
        expect(
          (
            await dana.db.execute({
              sql: "SELECT 1 FROM threads WHERE name = ? LIMIT 1",
              args: [blocked],
            })
          ).rows,
        ).toHaveLength(0);
        expect(
          (await earl.bridge.listSharedThreads("dana-desktop")).threads.some(
            (t) => t.threadName === blocked,
          ),
        ).toBe(false);
      }
    } finally {
      await danaReconnected.stop();
    }
  });

  it("fails closed with share_revoked and sends compensating unshare if a Talk thread grant is revoked while sync RPC is in flight", async () => {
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

    // 1. Trigger via REST grant -> onGrantChanged -> syncGrantedThread; revoke in DB mid-flight so
    //    ONLY the post-RPC re-fence handles compensating unshare and suppresses share persistence.
    const firstPause = setupPause("inflight-revoke");
    const grantReq = jsonRequest(earl, "POST", "/api/v1/links/dana-desktop/grants", {
      subjectKind: "thread",
      subjectId: "inflight-revoke",
    });
    try {
      await firstPause.entered;
      // Dana materialized the share during the in-flight RPC before Earl noticed the revocation.
      expect(
        (await dana.bridge.listSharedThreads("earl-host")).threads.some(
          (t) => t.threadName === "inflight-revoke",
        ),
      ).toBe(true);
      expect(
        await revokePeerGrant(earl.db, "dana-desktop", "thread", "inflight-revoke", Date.now()),
      ).toBe(true);
    } finally {
      firstPause.release();
    }
    const grantRes = await grantReq;
    expect(grantRes.status).toBe(201);

    expect(unshareRpcCalls).toContain("inflight-revoke");
    expect(
      (await earl.bridge.listSharedThreads("dana-desktop")).threads.some(
        (t) => t.threadName === "inflight-revoke",
      ),
    ).toBe(false);
    expect(await getPeerGrant(earl.db, "dana-desktop", "thread", "inflight-revoke")).toBeUndefined();
    expect(await getPriorSharedThread(earl.db, "inflight-revoke", "dana-desktop")).toBeTruthy();
    expect(
      (await dana.bridge.listSharedThreads("earl-host")).threads.some(
        (t) => t.threadName === "inflight-revoke",
      ),
    ).toBe(false);
    expect(await getPeerGrant(dana.db, "earl-host", "thread", "inflight-revoke")).toBeUndefined();

    // 2. Directly invoke syncGrantedThread and revoke via manager.revokePeerAccess mid-flight ->
    //    explicitly rejects 409 share_revoked and leaves zero active shares or grants on either node.
    const directRow = await earl.db.execute({
      sql: "SELECT thread_id FROM threads WHERE name = 'inflight-revoke-direct' LIMIT 1",
    });
    const directThreadId = String(directRow.rows[0]!.thread_id);
    await upsertPeerGrant(earl.db, {
      node: "dana-desktop",
      subjectKind: "thread",
      subjectId: "inflight-revoke-direct",
      threadId: directThreadId,
    });

    const secondPause = setupPause("inflight-revoke-direct");
    const syncPromise = (
      earl.bridge as unknown as {
        syncGrantedThread(node: string, thread: string, expectedThreadId?: string): Promise<unknown>;
      }
    ).syncGrantedThread("dana-desktop", "inflight-revoke-direct", directThreadId);
    try {
      await secondPause.entered;
      expect(
        await earl.manager.revokePeerAccess("dana-desktop", "thread", "inflight-revoke-direct"),
      ).toBe(true);
    } finally {
      secondPause.release();
    }
    await expect(syncPromise).rejects.toMatchObject({ code: "share_revoked", status: 409 });

    expect(unshareRpcCalls).toContain("inflight-revoke-direct");
    expect(
      (await earl.bridge.listSharedThreads("dana-desktop")).threads.some(
        (t) => t.threadName === "inflight-revoke-direct",
      ),
    ).toBe(false);
    expect(
      await getPeerGrant(earl.db, "dana-desktop", "thread", "inflight-revoke-direct"),
    ).toBeUndefined();
    expect(
      await getPriorSharedThread(earl.db, "inflight-revoke-direct", "dana-desktop"),
    ).toBeTruthy();
    expect(
      (await dana.bridge.listSharedThreads("earl-host")).threads.some(
        (t) => t.threadName === "inflight-revoke-direct",
      ),
    ).toBe(false);
    expect(
      await getPeerGrant(dana.db, "earl-host", "thread", "inflight-revoke-direct"),
    ).toBeUndefined();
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

    // Share `incarnation-check` so Dana materializes an active share + grant.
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
    expect(await getPeerGrant(dana.db, "earl-host", "thread", "incarnation-check")).toBeTruthy();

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
      requireActiveGrant: false,
      hadExistingGrant: false,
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

  it("exports dialer-granted agent to inviter roster after approval while keeping non-granted agents hidden", async () => {
    const earl = await createTalkNode("earl", "Earl");
    const milan = await createTalkNode("milan", "Milan");

    await seedLocalAgent(milan.db, milan.bus, {
      agentId: "a_milan_shared",
      name: "claude-shared",
      sessionId: "s_milan_shared",
    });
    await seedLocalAgent(milan.db, milan.bus, {
      agentId: "a_milan_private",
      name: "claude-private",
      sessionId: "s_milan_private",
    });

    const invRes = await jsonRequest(earl, "POST", "/api/v1/links/invites", {
      mode: "talk",
      expiresInMs: 60_000,
    });
    expect(invRes.status).toBe(201);
    const inviteCode = (invRes.body as { inviteCode: string }).inviteCode;

    const acceptRes = await jsonRequest(milan, "POST", "/api/v1/links/accept", { inviteCode });
    expect(acceptRes.status).toBe(201);

    await waitFor(async () =>
      (await earl.manager.listLinks()).some(
        (l) => l.node === "milan" && l.approvalState === "pending" && l.status === "connected",
      ),
    );

    const approveRes = await jsonRequest(earl, "POST", "/api/v1/links/milan/approve");
    expect(approveRes.status).toBe(200);

    await waitFor(async () =>
      (await milan.manager.listLinks()).some(
        (l) => l.node === "earl" && l.approvalState === "approved" && l.status === "connected",
      ),
    );

    // Before Milan grants any agent, Earl sees nothing from Milan.
    expect((await canonicalMembers(earl.db)).filter((m) => m.name.endsWith("@milan"))).toHaveLength(0);

    // Milan grants ONLY `a_milan_shared` to Earl.
    const grantRes = await jsonRequest(milan, "POST", "/api/v1/links/earl/grants", {
      subjectKind: "agent",
      subjectId: "a_milan_shared",
    });
    expect(grantRes.status).toBe(201);

    await waitFor(async () =>
      (await canonicalMembers(earl.db)).some(
        (m) => m.name === "claude-shared@milan" && m.presence === "online",
      ),
    );
    const earlMembers = await canonicalMembers(earl.db);
    expect(earlMembers.some((m) => m.name === "claude-private@milan")).toBe(false);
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
    expect(
      (
        await jsonRequest(sameAsEarl, "POST", "/api/v1/links/earl-2/grants", {
          subjectKind: "agent",
          subjectId: "a_same_earl_1",
        })
      ).status,
    ).toBe(201);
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
    expect(
      (
        await jsonRequest(milan1, "POST", "/api/v1/links/earl/grants", {
          subjectKind: "agent",
          subjectId: "a_milan1_1",
        })
      ).status,
    ).toBe(201);
    expect(
      (
        await jsonRequest(earl, "POST", "/api/v1/links/milan/grants", {
          subjectKind: "agent",
          subjectId: "a_earl_1",
        })
      ).status,
    ).toBe(201);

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
    expect(
      (
        await jsonRequest(milan2, "POST", "/api/v1/links/earl/grants", {
          subjectKind: "agent",
          subjectId: "a_milan2_1",
        })
      ).status,
    ).toBe(201);
    expect(
      (
        await jsonRequest(earl, "POST", "/api/v1/links/milan-2/grants", {
          subjectKind: "agent",
          subjectId: "a_earl_1",
        })
      ).status,
    ).toBe(201);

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
    expect(await getPeerGrant(earl.db, "milan", "agent", "a_earl_1")).toBeTruthy();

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

      // Attach a grant + shared thread to `earl`, then issue an explicit conflicting addOutboundLink -> 409!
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
      expect((await getPeerGrant(rawDb, firstClaimNode, "agent", "a_local_1"))?.capabilities).toEqual(["dm"]);
      expect((await getPeerGrant(rawDb, secondClaimNode, "agent", "a_local_1"))?.capabilities).toEqual([
        "dm",
        "session.read",
      ]);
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

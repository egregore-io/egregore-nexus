// @vitest-environment node
import { createServer, type Server } from "node:http";
import { applyGatewayDurableTestSchema } from "@server/store/tests/durableTestSchema";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import type { AddressInfo } from "node:net";
import type { Client } from "@libsql/client";
import { afterEach, describe, expect, it } from "vitest";
import WebSocket from "ws";

import {
  LOCAL_CLIENT_KEY_HEADER,
  LOCAL_IPC_TOKEN_HEADER,
} from "@server/auth/requestIdentity";
import { GatewayError, type CommandIntentSender, type GatewayCallerIdentity } from "@server/api/http";
import { COMMAND_KINDS } from "@server/command/ingress";
import type { ResolvedDaemonReplyTarget, ResolvedLocalCaller } from "@server/daemon/ipc";
import { initSchema as initConversationSchema } from "@server/conversation/store";
import { issueBearerToken } from "@server/identity/bearer";
import { applyCanonicalProjection, type CanonicalProjectionEvent } from "@server/projection/apply";
import { canonicalThreadMembers } from "@server/read/canonical";
import { GatewayChangeBus, gatewayChangeBus } from "@server/store/changeBus";
import { createGatewayStore } from "@server/store/client";
import { publishCanonicalMessageKeys } from "@server/store/repos/messages";
import { Kind, Locality, Tier, type SendRequest } from "@shared/types";
import { makeDispatch } from "../../routes/api/v1/$";
import { PeerBusBridge } from "./busBridge";
import { PeerLinkManager } from "./manager";
import { PEER_WS_PATH, resolvePeerWsUrl } from "./protocol";
import { getPeerSharedThread, insertPeerLink } from "./store";

interface LocalThreadState {
  threadId: string;
  name: string;
  members: Set<string>;
}

interface OwnerNodeHarness {
  name: string;
  ownerName: string;
  ipcToken: string;
  ownerBearerToken: string;
  db: Client;
  authDb: Client;
  changeBus: GatewayChangeBus;
  manager: PeerLinkManager;
  bridge: PeerBusBridge;
  commands: CommandIntentSender;
  dispatch: (req: Request) => Promise<Response>;
  localCallers: Map<string, ResolvedLocalCaller>;
  threads: Map<string, LocalThreadState>;
  receivedAgentDms: Array<{
    toAgentId?: string;
    toName?: string;
    body: string;
    caller?: GatewayCallerIdentity;
  }>;
  submittedMessagePosts: Array<{
    req: SendRequest & { expectedThreadId?: string };
    caller?: GatewayCallerIdentity;
  }>;
  setThreadCreateProjectionDelayMs: (delayMs: number) => void;
  setReplyTargetResolver: (
    resolver:
      | ((caller: GatewayCallerIdentity) => Promise<ResolvedDaemonReplyTarget | null>)
      | undefined,
  ) => void;
  server: Server;
  url: string;
  close: () => Promise<void>;
}

const harnesses: OwnerNodeHarness[] = [];

afterEach(async () => {
  while (harnesses.length > 0) {
    await harnesses.pop()!.close().catch(() => undefined);
  }
});

async function createOwnerNode(
  name: string,
  ownerName = "Owner",
  changeBus = new GatewayChangeBus(),
): Promise<OwnerNodeHarness> {
  const folder = await mkdtemp(join(tmpdir(), `nexus-owner-threads-${name}-`));
  const db = await createGatewayStore({ url: pathToFileURL(join(folder, "gateway.sqlite")).href });
  await applyGatewayDurableTestSchema(db);
  const authDb = await createGatewayStore({ url: pathToFileURL(join(folder, "auth.sqlite")).href });
  await applyGatewayDurableTestSchema(authDb);
  await initConversationSchema(authDb);

  const ipcToken = `ipc-boot-${name}-secret`;
  const localCallers = new Map<string, ResolvedLocalCaller>();
  const threads = new Map<string, LocalThreadState>();
  const receivedAgentDms: OwnerNodeHarness["receivedAgentDms"] = [];
  const submittedMessagePosts: OwnerNodeHarness["submittedMessagePosts"] = [];
  let threadCreateProjectionDelayMs = 0;
  let replyTargetResolver:
    | ((caller: GatewayCallerIdentity) => Promise<ResolvedDaemonReplyTarget | null>)
    | undefined;
  const seenIdempotency = new Map<string, string>();
  let seq = 0;
  let threadSeq = 0;
  let msgSeq = 0;

  const { accessToken: ownerBearerToken } = await issueBearerToken(
    {
      actor: {
        id: `human:${ownerName}`,
        name: ownerName,
        project: "default",
        kind: Kind.Human,
        locality: Locality.Local,
        tier: Tier.Admin,
        sessionId: `s_${ownerName}`,
        runtimeId: `s_${ownerName}`,
        clientKey: `ck_${ownerName}`,
        scopes: ["admin:*"],
      },
      scopes: ["admin:*"],
    },
    { db: authDb, now: Date.now },
  );

  // Default PeerLinkManager options (allowTalkMode intentionally omitted -> disabled by default).
  const manager = new PeerLinkManager({
    db: () => db,
    localNodeName: name,
    nexusHome: folder,
    machineIdReader: () => `test-machine-${folder}`,
    localOwnerName: () => ownerName,
    changeBus,
    reconnectInitialMs: 50,
    reconnectMaxMs: 120,
    pingIntervalMs: 5_000,
    rosterDebounceMs: 15,
  });
  await manager.start();

  let bridge!: PeerBusBridge;
  const projectEvent = async (
    kind: CanonicalProjectionEvent["kind"],
    payload: Record<string, unknown>,
  ) => {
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
    if (applied === "applied" && kind === "message.accepted") {
      publishCanonicalMessageKeys(changeBus, {
        messageId: String(payload.messageId),
        kind: String(payload.scope),
        fromName: typeof payload.fromName === "string" ? payload.fromName : undefined,
        fromAgentId: typeof payload.fromAgentId === "string" ? payload.fromAgentId : undefined,
        toName: typeof payload.toName === "string" ? payload.toName : undefined,
        toAgentId: typeof payload.toAgentId === "string" ? payload.toAgentId : undefined,
        threadId: typeof payload.threadId === "string" ? payload.threadId : undefined,
        summary: typeof payload.summary === "string" ? payload.summary : undefined,
        body: String(payload.body ?? ""),
        provenance: (payload.provenance as Record<string, unknown>) ?? {},
        createdAt: Number(payload.createdAt ?? event.occurredAt),
      });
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
        if (threads.has(threadName)) {
          throw new GatewayError(409, `thread already exists: ${threadName}`);
        }
        threadSeq += 1;
        const threadId = `th_${name}_${threadSeq}`;
        const members = new Set<string>();
        if (caller?.name) members.add(caller.name);
        for (const m of Array.isArray(p.members) ? p.members : []) {
          if (typeof m === "string" && m.trim()) members.add(m.trim());
        }
        threads.set(threadName, { threadId, name: threadName, members });
        const emitProjection = async () => {
          await projectEvent("thread.declared", { threadId, name: threadName, createdAt: Date.now() });
          await projectEvent("thread.membership.changed", {
            threadId,
            name: threadName,
            members: [...members],
          });
        };
        if (threadCreateProjectionDelayMs > 0) {
          setTimeout(() => {
            void emitProjection();
          }, threadCreateProjectionDelayMs);
        } else {
          await emitProjection();
        }
        return null as T;
      }

      if (kind === COMMAND_KINDS.threadAddMember) {
        const threadName = String(p.name ?? "");
        const member = String(p.member ?? "");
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
        submittedMessagePosts.push({ req: sendReq, caller });
        const idemKey = opts?.idempotencyKey ?? sendReq.idempotencyKey;
        if (idemKey && seenIdempotency.has(idemKey)) {
          return { messageId: seenIdempotency.get(idemKey)! } as T;
        }
        msgSeq += 1;
        const messageId = `m_${name}_${msgSeq}`;
        const fromName = caller?.name ?? ownerName;
        const createdAt = Date.now();

        if (sendReq.to.verb === "reply") {
          throw new GatewayError(
            400,
            "Gateway must resolve reply into a concrete post or dm target before daemon submit",
          );
        }
        const targetThreadName = sendReq.to.verb === "post" ? sendReq.to.thread : undefined;

        if (targetThreadName) {
          const row = threads.get(targetThreadName);
          if (!row) throw new GatewayError(404, `thread not found: ${targetThreadName}`);
          if (sendReq.expectedThreadId && sendReq.expectedThreadId !== row.threadId) {
            throw new GatewayError(409, `expectedThreadId mismatch: ${sendReq.expectedThreadId}`);
          }
          if (idemKey) seenIdempotency.set(idemKey, messageId);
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
            throw new GatewayError(404, `dm recipient not found: ${sendReq.to.agentId ?? sendReq.to.name}`);
          }
          if (idemKey) seenIdempotency.set(idemKey, messageId);
          const toAgentId = String(byId.rows[0].agent_id);
          const toName = String(byId.rows[0].name);
          receivedAgentDms.push({
            toAgentId,
            toName,
            body: sendReq.body,
            caller,
          });
          await projectEvent("message.accepted", {
            messageId,
            scope: "dm",
            fromName,
            fromAgentId: caller?.agentId,
            toName,
            toAgentId,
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

      throw new Error(`unexpected command in owner-link test harness: ${kind}`);
    },
  };

  bridge = new PeerBusBridge({
    db: () => db,
    manager,
    commands,
    changeBus,
    localOperatorName: () => ownerName,
  });
  bridge.register();

  const server = createServer((_req, res) => {
    res.statusCode = 404;
    res.end();
  });
  server.on("upgrade", (req, socket, head) => {
    const pathname = new URL(req.url ?? "/", "http://127.0.0.1").pathname;
    if (pathname === PEER_WS_PATH) {
      void manager.handleUpgrade(req, socket, head);
      return;
    }
    socket.destroy();
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", () => resolve()));
  const { port } = server.address() as AddressInfo;
  const url = `http://127.0.0.1:${port}`;

  const dispatch = makeDispatch({
    db: async () => authDb,
    canonicalDb: () => db,
    authMode: "remote",
    commands,
    messagePost: {
      send: (req, caller, opts) =>
        commands.submit(COMMAND_KINDS.messagePostSend, req, caller, opts),
    },
    humanReads: {
      markDelivered: async () => 0,
    },
    peerLinks: () => manager,
    peerBus: () => bridge,
    verifyLocalIpcToken: async (presented) => presented === ipcToken,
    resolveLocalClientKey: async (clientKey) => localCallers.get(clientKey) ?? null,
    resolveReplyTarget: async (caller) => (replyTargetResolver ? replyTargetResolver(caller) : null),
  });

  const harness: OwnerNodeHarness = {
    name,
    ownerName,
    ipcToken,
    ownerBearerToken,
    db,
    authDb,
    changeBus,
    manager,
    bridge,
    commands,
    dispatch,
    localCallers,
    threads,
    receivedAgentDms,
    submittedMessagePosts,
    setThreadCreateProjectionDelayMs(delayMs: number) {
      threadCreateProjectionDelayMs = delayMs;
    },
    setReplyTargetResolver(resolver) {
      replyTargetResolver = resolver;
    },
    server,
    url,
    async close() {
      await manager.stop();
      await new Promise<void>((resolve) => server.close(() => resolve()));
      db.close();
      authDb.close();
      await rm(folder, { recursive: true, force: true });
    },
  };
  harnesses.push(harness);
  return harness;
}

async function seedLocalAgent(
  node: OwnerNodeHarness,
  agentId: string,
  name: string,
  clientKey: string,
  harness = "claude",
): Promise<void> {
  const sessionId = `s_${agentId}`;
  await node.db.execute({
    sql: `INSERT INTO identities (agent_id, name, tier, metadata_json, updated_at)
          VALUES (?, ?, 'agent', ?, 1)`,
    args: [agentId, name, JSON.stringify({ kind: "agent", defaultHarness: harness })],
  });
  await node.db.execute({
    sql: `INSERT INTO runtime_descriptors (runtime_id, agent_id, session_id, harness, mode, backend, cwd, status, updated_at)
          VALUES (?, ?, ?, ?, 'headless', 'acp', '/tmp', 'online', 1)`,
    args: [sessionId, agentId, sessionId, harness],
  });
  node.localCallers.set(clientKey, {
    agentId,
    name,
    project: "default",
    sessionId,
    kind: "agent",
    locality: "local",
    tier: "agent",
  });
  node.changeBus.publish("runtime-snapshots");
  node.changeBus.publish("fleet-roster");
}

async function waitFor(predicate: () => Promise<boolean>, timeoutMs = 4_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((r) => setTimeout(r, 20));
  }
  throw new Error(`timed out after ${timeoutMs}ms`);
}

describe("Owner-link remote threads & bidirectional DM loop (E2E)", () => {
  it("runs the full two-node owner-link loop: Talk disabled by default (501), add remote member to existing thread, bidirectional post/reply, DM + reply to operator@desk with Idempotency-Key, and live DM long-poll wakeup", async () => {
    // The HTTP history handler subscribes to the process bus. Keep box2's
    // invalidations private so its commit cannot wake desk before desk commits.
    const desk = await createOwnerNode("desk", "Owner", gatewayChangeBus);
    const box2 = await createOwnerNode("box2", "Owner");

    // 1. Talk-only mode is disabled by default (owner links only).
    const talkInviteRes = await desk.dispatch(
      new Request("http://127.0.0.1/api/v1/links/invites", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          authorization: `Bearer ${desk.ownerBearerToken}`,
        },
        body: JSON.stringify({ mode: "talk" }),
      }),
    );
    expect(talkInviteRes.status).toBe(501);
    expect((await talkInviteRes.json()) as { error?: { code?: string } }).toMatchObject({
      error: { code: "talk_mode_disabled" },
    });

    const talkLinkRes = await desk.dispatch(
      new Request("http://127.0.0.1/api/v1/links", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          authorization: `Bearer ${desk.ownerBearerToken}`,
        },
        body: JSON.stringify({ node: "rogue", mode: "talk" }),
      }),
    );
    expect(talkLinkRes.status).toBe(501);
    await expect(desk.manager.createInvite({ mode: "talk" })).rejects.toMatchObject({
      code: "talk_mode_disabled",
      status: 501,
    });

    // Redeeming box2's own invite establishes the owner link without another approval.
    const { inviteCode } = await box2.manager.createInvite({
      node: "desk", mode: "owner", publicUrl: box2.url,
    });
    expect(inviteCode).toBeDefined();
    const accepted = await desk.manager.acceptInvite({ inviteCode: inviteCode! });
    expect(accepted.link.approvalState).toBe("approved");
    await waitFor(
      async () => desk.manager.isPeerConnected("box2") && box2.manager.isPeerConnected("desk"),
    );
    // Both sides automatically learned peer ownerName ("Owner") from peer.hello/peer.welcome.
    await waitFor(async () => {
      const box2Links = await box2.manager.listLinks();
      return box2Links.some((l) => l.node === "desk" && l.ownerName === "Owner" && l.approvalState === "approved");
    });

    // 2. Every local agent enters the linked roster without individual grants.
    await seedLocalAgent(box2, "a_box2_claude", "claude", "ck_box2_claude");
    await seedLocalAgent(box2, "a_box2_roster", "roster-only", "ck_box2_roster");
    await waitFor(async () => {
      const res = await desk.dispatch(
        new Request("http://127.0.0.1/api/v1/members?includeOffline=true", {
          headers: { authorization: `Bearer ${desk.ownerBearerToken}` },
        }),
      );
      if (res.status !== 200) return false;
      const rows = (await res.json()) as Array<{ name: string; remote?: boolean }>;
      return ["claude@box2", "roster-only@box2"].every((name) => rows.some((m) => m.name === name && m.remote === true));
    });

    // 3. Owner creates an existing local thread `#proj` on desk, then adds `claude@box2`.
    const createThreadRes = await desk.dispatch(
      new Request("http://127.0.0.1/api/v1/threads", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          authorization: `Bearer ${desk.ownerBearerToken}`,
        },
        body: JSON.stringify({ name: "proj" }),
      }),
    );
    expect(createThreadRes.status).toBe(201);

    const addMemberRes = await desk.dispatch(
      new Request("http://127.0.0.1/api/v1/threads/proj/members", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          authorization: `Bearer ${desk.ownerBearerToken}`,
        },
        body: JSON.stringify({ member: "claude@box2" }),
      }),
    );
    expect([200, 201]).toContain(addMemberRes.status);
    expect((await canonicalThreadMembers(desk.db, "proj"))?.members).toContain("claude@box2");
    expect((await canonicalThreadMembers(box2.db, "proj"))?.members).toContain("claude");

    // 4. Owner posts "check status" to `#proj` -> crosses to box2.
    const postRes = await desk.dispatch(
      new Request("http://127.0.0.1/api/v1/messages", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          authorization: `Bearer ${desk.ownerBearerToken}`,
        },
        body: JSON.stringify({ to: { verb: "post", thread: "proj" }, body: "check status" }),
      }),
    );
    expect(postRes.status).toBe(201);

    const box2ProjRows = await box2.db.execute(
      "SELECT message_id, from_name, body FROM bus_messages WHERE kind = 'thread' AND to_name = 'proj'",
    );
    expect(box2ProjRows.rows).toHaveLength(1);
    const operatorMirroredMsgId = String(box2ProjRows.rows[0]!.message_id);
    expect(box2ProjRows.rows[0]?.body).toBe("check status");

    // 5a. claude on box2 replies in `#proj` via local-IPC `verb: "post"`.
    const claudePostRes = await box2.dispatch(
      new Request("http://127.0.0.1/api/v1/messages", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "idempotency-key": "mcp:claude:proj-post-1",
          [LOCAL_IPC_TOKEN_HEADER]: box2.ipcToken,
          [LOCAL_CLIENT_KEY_HEADER]: "ck_box2_claude",
        },
        body: JSON.stringify({
          to: { verb: "post", thread: "proj" },
          body: "status green via post",
        }),
      }),
    );
    expect(claudePostRes.status).toBe(201);

    // 5b. claude on box2 replies via local-IPC `verb: "reply"` targeting Owner's mirrored messageId.
    // Gateway MUST convert explicit thread reply to concrete `{ verb: "post", thread: "proj", expectedThreadId }`.
    const box2SubmittedBefore = box2.submittedMessagePosts.length;
    const claudeReplyExplicitRes = await box2.dispatch(
      new Request("http://127.0.0.1/api/v1/messages", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "idempotency-key": "mcp:claude:proj-reply-1",
          [LOCAL_IPC_TOKEN_HEADER]: box2.ipcToken,
          [LOCAL_CLIENT_KEY_HEADER]: "ck_box2_claude",
        },
        body: JSON.stringify({
          to: { verb: "reply", messageId: operatorMirroredMsgId },
          body: "status green via explicit reply",
        }),
      }),
    );
    expect(claudeReplyExplicitRes.status).toBe(201);
    const explicitSubmitted = box2.submittedMessagePosts.slice(box2SubmittedBefore);
    expect(explicitSubmitted).toHaveLength(1);
    expect(explicitSubmitted[0]?.req).toMatchObject({
      to: { verb: "post", thread: "proj" },
      expectedThreadId: box2.threads.get("proj")!.threadId,
      body: "status green via explicit reply",
    });

    // 5c. Implicit SDK/REST `{ to: { verb: "reply" } }` without `messageId`:
    //     - returns 404 when daemon has no reply context (`null`) with zero messages sent,
    //     - resolves via `resolveReplyTarget(caller)` -> concrete `{ verb: "post", thread: "proj", expectedThreadId }` and mirrors to desk.
    const box2SubmittedBeforeMissingCtx = box2.submittedMessagePosts.length;
    box2.setReplyTargetResolver(async () => null);
    const claudeReplyNoCtxRes = await box2.dispatch(
      new Request("http://127.0.0.1/api/v1/messages", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "idempotency-key": "mcp:claude:proj-reply-none",
          [LOCAL_IPC_TOKEN_HEADER]: box2.ipcToken,
          [LOCAL_CLIENT_KEY_HEADER]: "ck_box2_claude",
        },
        body: JSON.stringify({
          to: { verb: "reply" },
          body: "must not send without reply context",
        }),
      }),
    );
    expect(claudeReplyNoCtxRes.status).toBe(404);
    expect((await claudeReplyNoCtxRes.json()) as { error?: { code?: string; message?: string } }).toMatchObject({
      error: { code: "not_found", message: "no conversation to reply to" },
    });
    expect(box2.submittedMessagePosts).toHaveLength(box2SubmittedBeforeMissingCtx);

    const observedReplyCallers: GatewayCallerIdentity[] = [];
    box2.setReplyTargetResolver(async (caller) => {
      observedReplyCallers.push(caller);
      return {
        kind: "post",
        thread: "proj",
        threadId: box2.threads.get("proj")!.threadId,
        messageId: operatorMirroredMsgId,
      };
    });
    const box2SubmittedBeforeImplicitPost = box2.submittedMessagePosts.length;
    const claudeReplyImplicitRes = await box2.dispatch(
      new Request("http://127.0.0.1/api/v1/messages", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "idempotency-key": "mcp:claude:proj-reply-2",
          [LOCAL_IPC_TOKEN_HEADER]: box2.ipcToken,
          [LOCAL_CLIENT_KEY_HEADER]: "ck_box2_claude",
        },
        body: JSON.stringify({
          to: { verb: "reply" },
          body: "status green via context reply",
        }),
      }),
    );
    expect(claudeReplyImplicitRes.status).toBe(201);
    expect(observedReplyCallers).toHaveLength(1);
    expect(observedReplyCallers[0]).toMatchObject({
      name: "claude",
      agentId: "a_box2_claude",
      clientKey: "ck_box2_claude",
    });
    const implicitSubmitted = box2.submittedMessagePosts.slice(box2SubmittedBeforeImplicitPost);
    expect(implicitSubmitted).toHaveLength(1);
    expect(implicitSubmitted[0]?.req).toMatchObject({
      to: { verb: "post", thread: "proj" },
      expectedThreadId: box2.threads.get("proj")!.threadId,
      body: "status green via context reply",
    });

    const deskHistoryRes = await desk.dispatch(
      new Request("http://127.0.0.1/api/v1/threads/proj/history", {
        headers: { authorization: `Bearer ${desk.ownerBearerToken}` },
      }),
    );
    expect(deskHistoryRes.status).toBe(200);
    const deskThreadRows = (await deskHistoryRes.json()) as Array<{ from: string; body: string }>;
    expect(deskThreadRows).toEqual(
      expect.arrayContaining([
        expect.objectContaining({ from: "claude@box2", body: "status green via post" }),
        expect.objectContaining({ from: "claude@box2", body: "status green via explicit reply" }),
        expect.objectContaining({ from: "claude@box2", body: "status green via context reply" }),
      ]),
    );
    expect(deskThreadRows.some((r) => r.body === "must not send without reply context")).toBe(false);

    // 6. Start an active live DM long-poll on desk by agentId (`a_box2_claude`), matching WebUI.
    const initialDmLongPollStartedAt = Date.now();
    const initialPollPromise = desk.dispatch(
      new Request("http://127.0.0.1/api/v1/dms/a_box2_claude/history?after=origin&waitMs=10000", {
        headers: { authorization: `Bearer ${desk.ownerBearerToken}` },
      }),
    );
    await waitFor(async () => gatewayChangeBus.waiterCount("dm:a_box2_claude") === 1);

    // 7a. Owner DMs `claude@box2` -> wakes the initial long-poll immediately.
    const operatorDmRes = await desk.dispatch(
      new Request("http://127.0.0.1/api/v1/messages", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          authorization: `Bearer ${desk.ownerBearerToken}`,
        },
        body: JSON.stringify({
          to: { verb: "dm", name: "claude@box2" },
          body: "status check dm",
        }),
      }),
    );
    expect(operatorDmRes.status).toBe(201);
    const initialPollRes = await initialPollPromise;
    expect(Date.now() - initialDmLongPollStartedAt).toBeLessThan(2_000);
    expect(initialPollRes.status).toBe(200);
    const initialRows = (await initialPollRes.json()) as Array<{
      messageId: string;
      body: string;
      cursor?: { opaque?: string };
    }>;
    expect(initialRows).toHaveLength(1);
    expect(initialRows[0]?.body).toBe("status check dm");
    const afterCursor = initialRows[0]?.cursor?.opaque;
    expect(afterCursor).toBeTruthy();

    // Find Owner's inbound DM messageId on box2.
    const box2DmRows = await box2.db.execute(
      "SELECT message_id, from_name, body FROM bus_messages WHERE kind = 'dm' AND to_agent_id = 'a_box2_claude'",
    );
    expect(box2DmRows.rows).toHaveLength(1);
    expect(box2DmRows.rows[0]?.from_name).toBe("Owner@desk");
    const operatorDmOnRemoteId = String(box2DmRows.rows[0]!.message_id);

    // Now start a second live DM long-poll waiting specifically for claude@box2's reply!
    const replyPollStartedAt = Date.now();
    const replyPollPromise = desk.dispatch(
      new Request(
        `http://127.0.0.1/api/v1/dms/a_box2_claude/history?after=${encodeURIComponent(afterCursor!)}&waitMs=10000`,
        {
          headers: { authorization: `Bearer ${desk.ownerBearerToken}` },
        },
      ),
    );
    await waitFor(async () => gatewayChangeBus.waiterCount("dm:a_box2_claude") === 1);

    // 7b. claude on box2 answers via `verb: "dm"` (`to: "Owner@desk"` with Idempotency-Key!).
    const claudeDmRes = await box2.dispatch(
      new Request("http://127.0.0.1/api/v1/messages", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "idempotency-key": "mcp:claude:dm-owner-1",
          [LOCAL_IPC_TOKEN_HEADER]: box2.ipcToken,
          [LOCAL_CLIENT_KEY_HEADER]: "ck_box2_claude",
        },
        body: JSON.stringify({
          to: { verb: "dm", name: "Owner@desk" },
          body: "all green Owner via dm",
        }),
      }),
    );
    expect(claudeDmRes.status).toBe(201);

    // Live DM long-poll on desk wakes up in < 2000ms with claude@box2's reply!
    const replyPollRes = await replyPollPromise;
    expect(Date.now() - replyPollStartedAt).toBeLessThan(2_000);
    expect(replyPollRes.status).toBe(200);
    const replyPollRows = (await replyPollRes.json()) as Array<{
      messageId: string;
      from: string;
      body: string;
    }>;
    expect(replyPollRows).toHaveLength(1);
    expect(replyPollRows[0]).toMatchObject({
      from: "claude@box2",
      body: "all green Owner via dm",
    });
    const projectedReply = await desk.db.execute({
      sql: "SELECT to_name FROM bus_messages WHERE message_id = ?",
      args: [replyPollRows[0]!.messageId],
    });
    expect(projectedReply.rows[0]?.to_name).toBe("Owner");

    // 7c. claude on box2 also answers via `verb: "reply"` (replying to Owner's inbound DM messageId with Idempotency-Key!).
    const claudeDmReplyRes = await box2.dispatch(
      new Request("http://127.0.0.1/api/v1/messages", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "idempotency-key": "mcp:claude:dm-reply-owner-1",
          [LOCAL_IPC_TOKEN_HEADER]: box2.ipcToken,
          [LOCAL_CLIENT_KEY_HEADER]: "ck_box2_claude",
        },
        body: JSON.stringify({
          to: { verb: "reply", messageId: operatorDmOnRemoteId },
          body: "all green Owner via reply",
        }),
      }),
    );
    expect(claudeDmReplyRes.status).toBe(201);

    // An unrelated local agent on box2 MUST NOT reply to claude's private remote DM messageId (403).
    await seedLocalAgent(box2, "a_box2_rogue", "rogue", "ck_box2_rogue");
    const rogueReplyRes = await box2.dispatch(
      new Request("http://127.0.0.1/api/v1/messages", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "idempotency-key": "mcp:rogue:dm-reply-hijack",
          [LOCAL_IPC_TOKEN_HEADER]: box2.ipcToken,
          [LOCAL_CLIENT_KEY_HEADER]: "ck_box2_rogue",
        },
        body: JSON.stringify({
          to: { verb: "reply", messageId: operatorDmOnRemoteId },
          body: "hijacked reply must fail 403",
        }),
      }),
    );
    expect(rogueReplyRes.status).toBe(403);

    // 7d. claude on box2 also answers via implicit SDK `{ to: { verb: "reply" } }` without `messageId`
    //     when `resolveReplyTarget` returns `{ kind: "dm", toName: "Owner@desk" }` -> routes to desk via trySendRemoteDm.
    box2.setReplyTargetResolver(async () => ({
      kind: "dm",
      toName: "Owner@desk",
      messageId: operatorDmOnRemoteId,
    }));
    const claudeDmImplicitReplyRes = await box2.dispatch(
      new Request("http://127.0.0.1/api/v1/messages", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "idempotency-key": "mcp:claude:dm-reply-owner-implicit-1",
          [LOCAL_IPC_TOKEN_HEADER]: box2.ipcToken,
          [LOCAL_CLIENT_KEY_HEADER]: "ck_box2_claude",
        },
        body: JSON.stringify({
          to: { verb: "reply" },
          body: "all green Owner via implicit reply",
        }),
      }),
    );
    expect(claudeDmImplicitReplyRes.status).toBe(201);

    const finalDmHistory = await desk.dispatch(
      new Request("http://127.0.0.1/api/v1/dms/a_box2_claude/history", {
        headers: { authorization: `Bearer ${desk.ownerBearerToken}` },
      }),
    );
    expect(finalDmHistory.status).toBe(200);
    const finalDmRows = (await finalDmHistory.json()) as Array<{ body: string }>;
    expect(finalDmRows.map((r) => r.body)).toEqual([
      "status check dm",
      "all green Owner via dm",
      "all green Owner via reply",
      "all green Owner via implicit reply",
    ]);
  });

  it("keeps operator-targeted idempotent DMs strictly disjoint from same-named local agents while still rejecting unprojected non-operator targets 404", async () => {
    const desk = await createOwnerNode("desk", "Owner");
    const box2 = await createOwnerNode("box2", "Owner");

    // Seed an agent on desk whose display name matches the operator name ("Owner"), plus claude on box2.
    await seedLocalAgent(desk, "a_owner_bot", "Owner", "ck_owner_bot");
    await seedLocalAgent(box2, "a_box2_claude", "claude", "ck_box2_claude");

    const { token } = await box2.manager.createInboundLink("desk", undefined, "owner");
    await desk.manager.addOutboundLink("box2", box2.url, token, "owner");
    await waitFor(
      async () => desk.manager.isPeerConnected("box2") && box2.manager.isPeerConnected("desk"),
    );
    await waitFor(async () => {
      const box2Links = await box2.manager.listLinks();
      return box2Links.some((l) => l.node === "desk" && l.ownerName === "Owner");
    });

    // Even if desk had a same-named agent, an operator-targeted reply (`operator@desk`) routes ONLY
    // to the disjoint operator sink on desk (never invoking `a_owner_bot`).
    const opDm = await box2.dispatch(
      new Request("http://127.0.0.1/api/v1/messages", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "idempotency-key": "mcp:claude:op-only-1",
          [LOCAL_IPC_TOKEN_HEADER]: box2.ipcToken,
          [LOCAL_CLIENT_KEY_HEADER]: "ck_box2_claude",
        },
        body: JSON.stringify({
          to: { verb: "dm", name: "operator@desk" },
          body: "for human operator only",
        }),
      }),
    );
    expect(opDm.status).toBe(201);
    expect(desk.receivedAgentDms).toHaveLength(0);
    const deskOpRows = await desk.db.execute(
      "SELECT from_name, to_name, to_agent_id, body FROM bus_messages WHERE body = 'for human operator only'",
    );
    expect(deskOpRows.rows).toHaveLength(1);
    expect(deskOpRows.rows[0]).toMatchObject({
      from_name: "claude@box2",
      to_name: "Owner",
      to_agent_id: null,
      body: "for human operator only",
    });

    // Unprojected non-operator target on an owner link with Idempotency-Key still fails closed 404.
    const ghostDm = await box2.dispatch(
      new Request("http://127.0.0.1/api/v1/messages", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "idempotency-key": "mcp:claude:ghost-1",
          [LOCAL_IPC_TOKEN_HEADER]: box2.ipcToken,
          [LOCAL_CLIENT_KEY_HEADER]: "ck_box2_claude",
        },
        body: JSON.stringify({
          to: { verb: "dm", name: "ghost@desk" },
          body: "must fail closed",
        }),
      }),
    );
    expect(ghostDm.status).toBe(404);
  });

  it("excludes persisted mode='talk' peer links at runtime when allowTalkMode is false while allowing operator inspection and deletion", async () => {
    const desk = await createOwnerNode("desk", "Owner");
    const box2 = await createOwnerNode("box2", "Owner");
    const talkToken = "nxlink_persisted_talk_token_1234567890";

    // Seed persisted `mode='talk'` rows directly in SQLite (simulating pre-existing DB state).
    await insertPeerLink(box2.db, {
      node: "desk",
      direction: "inbound",
      mode: "talk",
      approvalState: "pending",
      token: talkToken,
      now: Date.now(),
    });
    await insertPeerLink(desk.db, {
      node: "box2",
      url: box2.url,
      direction: "outbound",
      mode: "talk",
      approvalState: "approved",
      token: talkToken,
      now: Date.now(),
    });

    // Restart managers with default options (allowTalkMode === false).
    await desk.manager.stop();
    await box2.manager.stop();
    const restartedDesk = new PeerLinkManager({
      db: () => desk.db,
      localNodeName: "desk",
      localNodeId: desk.manager.localNodeId,
      localOwnerName: () => "Owner",
      changeBus: desk.changeBus,
      reconnectInitialMs: 50,
      reconnectMaxMs: 120,
    });
    const restartedBox2 = new PeerLinkManager({
      db: () => box2.db,
      localNodeName: "box2",
      localNodeId: box2.manager.localNodeId,
      localOwnerName: () => "Owner",
      changeBus: box2.changeBus,
      reconnectInitialMs: 50,
      reconnectMaxMs: 120,
    });
    const box2UpgradeServer = createServer((_req, res) => {
      res.statusCode = 404;
      res.end();
    });
    box2UpgradeServer.on("upgrade", (req, socket, head) => {
      const pathname = new URL(req.url ?? "/", "http://127.0.0.1").pathname;
      if (pathname === PEER_WS_PATH) {
        void restartedBox2.handleUpgrade(req, socket, head);
        return;
      }
      socket.destroy();
    });
    await new Promise<void>((resolve) => box2UpgradeServer.listen(0, "127.0.0.1", () => resolve()));
    try {
      const box2Addr = box2UpgradeServer.address() as AddressInfo;
      const box2HttpUrl = `http://127.0.0.1:${box2Addr.port}`;
      await restartedBox2.start();
      await restartedDesk.start();

      // Outbound persisted Talk link must NEVER dial when allowTalkMode is false.
      await new Promise((resolve) => setTimeout(resolve, 150));
      expect(restartedDesk.isPeerConnected("box2")).toBe(false);
      expect(restartedBox2.isPeerConnected("desk")).toBe(false);
      const deskLinks = await restartedDesk.listLinks();
      expect(deskLinks).toEqual([
        expect.objectContaining({
          node: "box2",
          mode: "talk",
          status: "disconnected",
        }),
      ]);

      // Inbound WS upgrade presenting the persisted Talk link token must be rejected 403.
      const upgradeStatus = await new Promise<number>((resolve, reject) => {
        const ws = new WebSocket(resolvePeerWsUrl(box2HttpUrl), {
          headers: {
            authorization: `Bearer ${talkToken}`,
            "x-nexus-link-protocol": "2",
            "x-nexus-peer-node": "desk",
          },
        });
        ws.once("unexpected-response", (_req, res) => {
          resolve(res.statusCode ?? 0);
          ws.close();
        });
        ws.once("open", () => {
          ws.close();
          reject(new Error("persisted Talk link inbound upgrade must be rejected"));
        });
        ws.once("error", () => undefined);
      });
      expect(upgradeStatus).toBe(403);

      // Talk approval still requires explicit opt-in.
      await expect(restartedBox2.approveLink("desk")).rejects.toMatchObject({
        code: "talk_mode_disabled",
        status: 501,
      });
      // Grant management is retired independently of the link's mode or approval state.
      for (const operation of [
        () => restartedBox2.grantPeerAccess("desk", "agent", "a_any"),
        () => restartedBox2.revokePeerAccess("desk", "agent", "a_any"),
        () => restartedBox2.revokeAllPeerAccess("desk"),
        () => restartedBox2.listGrants("desk"),
      ]) await expect(operation()).rejects.toMatchObject({ code: "peer_grants_retired", status: 410 });

      // Operator inspection, refusal, and link deletion still succeed on persisted Talk links.
      expect(await restartedBox2.listLinks()).toHaveLength(1);
      expect(await restartedBox2.refuseLink("desk")).toMatchObject({
        node: "desk",
        mode: "talk",
        approvalState: "refused",
      });
      expect(await restartedBox2.removeLink("desk")).toBe(true);
      expect(await restartedBox2.listLinks()).toHaveLength(0);
      expect(await restartedDesk.removeLink("box2")).toBe(true);
      expect(await restartedDesk.listLinks()).toHaveLength(0);
    } finally {
      await restartedDesk.stop();
      await restartedBox2.stop();
      await new Promise<void>((resolve) => box2UpgradeServer.close(() => resolve()));
    }
  });

  it("handles async thread.declared projection on POST /threads with remote members, unshared remote member removal, and local member removal projection", async () => {
    const desk = await createOwnerNode("desk", "Owner");
    const box2 = await createOwnerNode("box2", "Owner");
    const { token } = await box2.manager.createInboundLink("desk", undefined, "owner");
    await desk.manager.addOutboundLink("box2", box2.url, token, "owner");
    await waitFor(
      async () => desk.manager.isPeerConnected("box2") && box2.manager.isPeerConnected("desk"),
    );

    await seedLocalAgent(box2, "a_box2_claude", "claude", "ck_box2_claude");
    await seedLocalAgent(desk, "a_desk_local", "local-agent", "ck_desk_local");
    await waitFor(async () => {
      const res = await desk.dispatch(
        new Request("http://127.0.0.1/api/v1/members?includeOffline=true", {
          headers: { authorization: `Bearer ${desk.ownerBearerToken}` },
        }),
      );
      if (res.status !== 200) return false;
      const rows = (await res.json()) as Array<{ name: string; remote?: boolean }>;
      return rows.some((m) => m.name === "claude@box2" && m.remote === true);
    });

    // 1. POST /api/v1/threads with remote member succeeds even when thread.declared lands 60ms asynchronously.
    desk.setThreadCreateProjectionDelayMs(60);
    const createAsyncRes = await desk.dispatch(
      new Request("http://127.0.0.1/api/v1/threads", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          authorization: `Bearer ${desk.ownerBearerToken}`,
        },
        body: JSON.stringify({
          name: "async-proj",
          members: ["claude@box2", "local-agent"],
        }),
      }),
    );
    desk.setThreadCreateProjectionDelayMs(0);
    expect(createAsyncRes.status).toBe(201);
    expect((await canonicalThreadMembers(box2.db, "async-proj"))?.members).toContain("claude");

    // 2. Removing a local member removes them from GET /api/v1/threads immediately after projection.
    const removeLocalRes = await desk.dispatch(
      new Request("http://127.0.0.1/api/v1/threads/async-proj/members/local-agent", {
        method: "DELETE",
        headers: { authorization: `Bearer ${desk.ownerBearerToken}` },
      }),
    );
    expect(removeLocalRes.status).toBe(200);
    const threadsListRes = await desk.dispatch(
      new Request("http://127.0.0.1/api/v1/threads", {
        headers: { authorization: `Bearer ${desk.ownerBearerToken}` },
      }),
    );
    expect(threadsListRes.status).toBe(200);
    const listedThreads = (await threadsListRes.json()) as Array<{ name: string; members: string[] }>;
    const asyncProj = listedThreads.find((t) => t.name === "async-proj");
    expect(asyncProj).toBeDefined();
    expect(asyncProj?.members).not.toContain("local-agent");

    // 3. Removing a remote member from an unshared thread succeeds cleanly without 403 peer refusal.
    const createUnsharedRes = await desk.dispatch(
      new Request("http://127.0.0.1/api/v1/threads", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          authorization: `Bearer ${desk.ownerBearerToken}`,
        },
        body: JSON.stringify({ name: "unshared-cleanup" }),
      }),
    );
    expect(createUnsharedRes.status).toBe(201);
    const removeOrphanedRes = await desk.dispatch(
      new Request("http://127.0.0.1/api/v1/threads/unshared-cleanup/members/claude%40box2", {
        method: "DELETE",
        headers: { authorization: `Bearer ${desk.ownerBearerToken}` },
      }),
    );
    expect(removeOrphanedRes.status).toBe(200);
  });

  it("fails closed 503 when peerBus is active without resolveReplyTarget and 409 on shared thread identity mismatch", async () => {
    const desk = await createOwnerNode("desk", "Owner");
    const box2 = await createOwnerNode("box2", "Owner");
    const { token } = await box2.manager.createInboundLink("desk", undefined, "owner");
    await desk.manager.addOutboundLink("box2", box2.url, token, "owner");
    await waitFor(
      async () => desk.manager.isPeerConnected("box2") && box2.manager.isPeerConnected("desk"),
    );

    await seedLocalAgent(box2, "a_box2_claude", "claude", "ck_box2_claude");
    const createRes = await desk.dispatch(
      new Request("http://127.0.0.1/api/v1/threads", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          authorization: `Bearer ${desk.ownerBearerToken}`,
        },
        body: JSON.stringify({
          name: "proj",
          members: ["claude@box2"],
        }),
      }),
    );
    expect(createRes.status).toBe(201);
    await waitFor(async () => (await canonicalThreadMembers(box2.db, "proj"))?.members.includes("claude") === true);

    // 1. peerBus active without resolveReplyTarget -> 503 service_unavailable, ZERO messages sent.
    const noResolverDispatch = makeDispatch({
      db: async () => box2.authDb,
      canonicalDb: () => box2.db,
      authMode: "remote",
      commands: box2.commands,
      messagePost: {
        send: (req, caller, opts) =>
          box2.commands.submit(COMMAND_KINDS.messagePostSend, req, caller, opts),
      },
      humanReads: { markDelivered: async () => 0 },
      peerLinks: () => box2.manager,
      peerBus: () => box2.bridge,
      verifyLocalIpcToken: async (presented) => presented === box2.ipcToken,
      resolveLocalClientKey: async (clientKey) => box2.localCallers.get(clientKey) ?? null,
    });
    const submittedBefore503 = box2.submittedMessagePosts.length;
    const missingResolverRes = await noResolverDispatch(
      new Request("http://127.0.0.1/api/v1/messages", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "idempotency-key": "mcp:claude:no-resolver",
          [LOCAL_IPC_TOKEN_HEADER]: box2.ipcToken,
          [LOCAL_CLIENT_KEY_HEADER]: "ck_box2_claude",
        },
        body: JSON.stringify({
          to: { verb: "reply" },
          body: "must fail closed without resolver",
        }),
      }),
    );
    expect(missingResolverRes.status).toBe(503);
    expect((await missingResolverRes.json()) as { error?: { code?: string } }).toMatchObject({
      error: { code: "service_unavailable" },
    });
    expect(box2.submittedMessagePosts).toHaveLength(submittedBefore503);

    // 2. Daemon unavailable in resolveReplyTarget -> 503 service_unavailable, ZERO messages sent.
    box2.setReplyTargetResolver(async () => {
      throw new Error("daemon IPC endpoint unavailable");
    });
    const daemonDownRes = await box2.dispatch(
      new Request("http://127.0.0.1/api/v1/messages", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "idempotency-key": "mcp:claude:daemon-down",
          [LOCAL_IPC_TOKEN_HEADER]: box2.ipcToken,
          [LOCAL_CLIENT_KEY_HEADER]: "ck_box2_claude",
        },
        body: JSON.stringify({
          to: { verb: "reply" },
          body: "must fail closed when daemon down",
        }),
      }),
    );
    expect(daemonDownRes.status).toBe(503);
    expect((await daemonDownRes.json()) as { error?: { code?: string } }).toMatchObject({
      error: { code: "service_unavailable" },
    });
    expect(box2.submittedMessagePosts).toHaveLength(submittedBefore503);

    // 3. Resolved reply threadId mismatches active sharedThreadTarget.localThreadId -> 409 thread_identity_mismatch.
    box2.setReplyTargetResolver(async () => ({
      kind: "post",
      thread: "proj",
      threadId: "th_stale_other",
    }));
    const mismatchRes = await box2.dispatch(
      new Request("http://127.0.0.1/api/v1/messages", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "idempotency-key": "mcp:claude:thread-mismatch",
          [LOCAL_IPC_TOKEN_HEADER]: box2.ipcToken,
          [LOCAL_CLIENT_KEY_HEADER]: "ck_box2_claude",
        },
        body: JSON.stringify({
          to: { verb: "reply" },
          body: "must reject thread identity mismatch",
        }),
      }),
    );
    expect(mismatchRes.status).toBe(409);
    expect((await mismatchRes.json()) as { error?: { code?: string } }).toMatchObject({
      error: { code: "thread_identity_mismatch" },
    });
    expect(box2.submittedMessagePosts).toHaveLength(submittedBefore503);
  });

  it("waits for async thread.declared projection on BOTH origin and receiving peer on POST /api/v1/threads and enables immediate bidirectional messaging", async () => {
    const desk = await createOwnerNode("desk", "Owner");
    const box2 = await createOwnerNode("box2", "Owner");
    const { token } = await box2.manager.createInboundLink("desk", undefined, "owner");
    await desk.manager.addOutboundLink("box2", box2.url, token, "owner");
    await waitFor(
      async () => desk.manager.isPeerConnected("box2") && box2.manager.isPeerConnected("desk"),
    );

    await seedLocalAgent(box2, "a_box2_claude", "claude", "ck_box2_claude");
    await waitFor(async () => {
      const res = await desk.dispatch(
        new Request("http://127.0.0.1/api/v1/members?includeOffline=true", {
          headers: { authorization: `Bearer ${desk.ownerBearerToken}` },
        }),
      );
      if (res.status !== 200) return false;
      const rows = (await res.json()) as Array<{ name: string; remote?: boolean }>;
      return rows.some((m) => m.name === "claude@box2" && m.remote === true);
    });

    const threadName = "web-smoke-async";
    desk.setThreadCreateProjectionDelayMs(60);
    box2.setThreadCreateProjectionDelayMs(60);

    const createRes = await desk.dispatch(
      new Request("http://127.0.0.1/api/v1/threads", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          authorization: `Bearer ${desk.ownerBearerToken}`,
        },
        body: JSON.stringify({
          name: threadName,
          members: ["claude@box2"],
        }),
      }),
    );
    desk.setThreadCreateProjectionDelayMs(0);
    box2.setThreadCreateProjectionDelayMs(0);
    expect(createRes.status).toBe(201);

    await waitFor(async () => {
      const res = await desk.dispatch(
        new Request("http://127.0.0.1/api/v1/threads", {
          headers: { authorization: `Bearer ${desk.ownerBearerToken}` },
        }),
      );
      if (res.status !== 200) return false;
      const rows = (await res.json()) as Array<{ name: string; members: string[] }>;
      const entry = rows.find((t) => t.name === threadName);
      return Boolean(entry?.members.includes("Owner") && entry.members.includes("claude@box2"));
    });

    const deskThreadsRes = await desk.dispatch(
      new Request("http://127.0.0.1/api/v1/threads", {
        headers: { authorization: `Bearer ${desk.ownerBearerToken}` },
      }),
    );
    expect(deskThreadsRes.status).toBe(200);
    const deskThreads = (await deskThreadsRes.json()) as Array<{
      threadId: string;
      name: string;
      members: string[];
    }>;
    const deskThread = deskThreads.find((t) => t.name === threadName);
    expect(deskThread?.members).toEqual(expect.arrayContaining(["Owner", "claude@box2"]));

    const box2ThreadsRes = await box2.dispatch(
      new Request("http://127.0.0.1/api/v1/threads", {
        headers: { authorization: `Bearer ${box2.ownerBearerToken}` },
      }),
    );
    expect(box2ThreadsRes.status).toBe(200);
    const box2Threads = (await box2ThreadsRes.json()) as Array<{
      threadId: string;
      name: string;
      members: string[];
    }>;
    const box2Thread = box2Threads.find((t) => t.name === threadName);
    expect(box2Thread?.members).toEqual(expect.arrayContaining(["Owner@desk", "claude"]));

    const deskShare = await getPeerSharedThread(desk.db, threadName, "box2");
    const box2Share = await getPeerSharedThread(box2.db, threadName, "desk");
    expect(deskShare).toBeDefined();
    expect(box2Share).toBeDefined();
    expect(deskShare?.threadId).toBe(deskThread?.threadId);
    expect(box2Share?.threadId).toBe(box2Thread?.threadId);
    expect(deskShare?.remoteThreadId).toBe(box2Share?.threadId);
    expect(box2Share?.remoteThreadId).toBe(deskShare?.threadId);

    const deskPostRes = await desk.dispatch(
      new Request("http://127.0.0.1/api/v1/messages", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          authorization: `Bearer ${desk.ownerBearerToken}`,
        },
        body: JSON.stringify({
          to: { verb: "post", thread: threadName },
          body: "hello from desk",
        }),
      }),
    );
    expect(deskPostRes.status).toBe(201);

    const box2PostRes = await box2.dispatch(
      new Request("http://127.0.0.1/api/v1/messages", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "idempotency-key": "mcp:claude:web-smoke-async-reply",
          [LOCAL_IPC_TOKEN_HEADER]: box2.ipcToken,
          [LOCAL_CLIENT_KEY_HEADER]: "ck_box2_claude",
        },
        body: JSON.stringify({
          to: { verb: "post", thread: threadName },
          body: "hello from claude",
        }),
      }),
    );
    expect(box2PostRes.status).toBe(201);

    const box2HistoryRes = await box2.dispatch(
      new Request(`http://127.0.0.1/api/v1/threads/${threadName}/history`, {
        headers: { authorization: `Bearer ${box2.ownerBearerToken}` },
      }),
    );
    expect(box2HistoryRes.status).toBe(200);
    const box2History = (await box2HistoryRes.json()) as Array<{ from: string; body: string }>;
    expect(box2History).toEqual(
      expect.arrayContaining([
        expect.objectContaining({ from: "Owner@desk", body: "hello from desk" }),
        expect.objectContaining({ from: "claude", body: "hello from claude" }),
      ]),
    );

    const deskHistoryRes = await desk.dispatch(
      new Request(`http://127.0.0.1/api/v1/threads/${threadName}/history`, {
        headers: { authorization: `Bearer ${desk.ownerBearerToken}` },
      }),
    );
    expect(deskHistoryRes.status).toBe(200);
    const deskHistory = (await deskHistoryRes.json()) as Array<{ from: string; body: string }>;
    expect(deskHistory).toEqual(
      expect.arrayContaining([
        expect.objectContaining({ from: "Owner", body: "hello from desk" }),
        expect.objectContaining({ from: "claude@box2", body: "hello from claude" }),
      ]),
    );
  });
});

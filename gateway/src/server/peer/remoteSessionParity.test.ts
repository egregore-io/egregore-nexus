import { createServer, type Server } from "node:http";
import { applyGatewayDurableTestSchema } from "@server/store/tests/durableTestSchema";
import type { AddressInfo } from "node:net";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import type { Client } from "@libsql/client";
import { WebSocket } from "ws";
import { afterEach, describe, expect, it } from "vitest";

import { createGatewayStore } from "@server/store/client";
import { GatewayChangeBus } from "@server/store/changeBus";
import { canonicalMembers } from "@server/read/canonical";
import { makeDispatch } from "../../routes/api/v1/$";
import {
  asLocalOperator,
  asLocalOperatorHandler,
  TEST_LOCAL_OPERATOR_TOKEN,
  testLocalOperatorDeps,
} from "../../test/localOperator";
import { observeScoped } from "@server/httpApi/agui.observe";
import { handleConversationQueueGet } from "@server/command/sessionQueue";
import { attachAguiWsUpgrade, CommandQueueHub } from "@server/agui/ws.mjs";
import { createGatewayPushEvents, type GatewayPushEvents } from "@server/agui/pushEventsBus.mjs";
import { PeerLinkManager } from "./manager";
import { PEER_WS_PATH } from "./protocol";
import { registerPeerSessionHandlers, type PeerHomeAuthorizedContext } from "./sessionProxy";

interface TwoNode {
  folder: string;
  db: Client;
  bus: GatewayChangeBus;
  pushEvents: GatewayPushEvents;
  manager: PeerLinkManager;
  server: Server;
  url: string;
  port: number;
  close: () => Promise<void>;
}

const cleanupFns: Array<() => Promise<void>> = [];

afterEach(async () => {
  while (cleanupFns.length > 0) {
    const fn = cleanupFns.pop()!;
    await fn().catch(() => undefined);
  }
});

async function createNode(name: string): Promise<TwoNode> {
  const folder = await mkdtemp(join(tmpdir(), `nexus-t1084-sess-${name}-`));
  const db = await createGatewayStore({ url: pathToFileURL(join(folder, "peer.sqlite")).href });
  await applyGatewayDurableTestSchema(db);
  const bus = new GatewayChangeBus();
  const pushEvents = createGatewayPushEvents();
  const manager = new PeerLinkManager({
    db: () => db,
    localNodeName: name,
    nexusHome: folder,
    machineIdReader: () => `test-machine-${folder}`,
    changeBus: bus,
    allowTalkMode: true,
    reconnectInitialMs: 80,
    reconnectMaxMs: 200,
    pingIntervalMs: 5_000,
    rosterDebounceMs: 15,
  });
  await manager.start();
  const server = createServer((_req, res) => {
    res.statusCode = 404;
    res.end();
  });
  server.on("upgrade", (req, socket, head) => {
    if (new URL(req.url ?? "/", "http://127.0.0.1").pathname === PEER_WS_PATH) {
      void manager.handleUpgrade(req, socket, head);
      return;
    }
    socket.destroy();
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", () => resolve()));
  const port = (server.address() as AddressInfo).port;
  const node: TwoNode = {
    folder,
    db,
    bus,
    pushEvents,
    manager,
    server,
    url: `http://127.0.0.1:${port}`,
    port,
    async close() {
      await manager.stop();
      server.closeAllConnections?.();
      await new Promise<void>((resolve) => server.close(() => resolve()));
      db.close();
      await rm(folder, { recursive: true, force: true });
    },
  };
  cleanupFns.push(() => node.close());
  return node;
}

async function waitFor(predicate: () => Promise<boolean> | boolean, timeoutMs = 4_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  throw new Error(`timed out after ${timeoutMs}ms`);
}

async function seedRemoteAgent(db: Client, agentId: string, name: string, sessionId: string) {
  const now = Date.now();
  await db.batch(
    [
      {
        sql: `INSERT INTO identities (agent_id, name, owner, role, tier, metadata_json, updated_at)
              VALUES (?, ?, 'operator', 'agent', 'agent', '{"kind":"local.agent","project":"default"}', ?)`,
        args: [agentId, name, now],
      },
      {
        sql: `INSERT INTO runtime_descriptors
              (runtime_id, agent_id, session_id, harness, mode, backend, cwd, native_resume_key, status, updated_at)
              VALUES (?, ?, ?, 'claude', 'headed', 'pty', '/work/repo', NULL, 'online', ?)`,
        args: [sessionId, agentId, sessionId, now],
      },
    ],
    "write",
  );
}

describe("Owner-peer remote session parity: push (model/transcript) + queue snapshot/stream", () => {
  it("delivers remote session.model & transcript.updated pushes and queue snapshot/transitions over Owner links while denying Talk links", async () => {
    const desk = await createNode("workstation-a");
    const box = await createNode("agent-box");
    const talkPeer = await createNode("talk-peer");

    await seedRemoteAgent(box.db, "a_vertex", "Vertex", "s_vertex");

    const boxQueueEvents: Array<Record<string, unknown>> = [];
    const boxQueueSnapshot = {
      target: "Vertex",
      sessionId: "s_vertex",
      seq: 7,
      turnState: "idle",
      steerCapability: "native",
      commands: [],
      observation: {
        state: "fresh",
        turnActive: false,
      },
    };
    const seenQueuePeerAuths: Array<PeerHomeAuthorizedContext | undefined> = [];

    const boxDispatch = asLocalOperator(
      makeDispatch({
        ...testLocalOperatorDeps,
        db: async () => box.db,
        canonicalDb: () => box.db,
        authMode: "local-operator",
        sessionEvents: {
          fanout: {
            subscribe: (_sessionId: string, subscriber: { onFrame: (frame: unknown) => void }) => {
              queueMicrotask(() => {
                subscriber.onFrame({
                  id: "1",
                  seq: 1,
                  type: "turn.text",
                  sessionId: "s_vertex",
                  text: "hello from remote Vertex",
                });
              });
              return { close() {} };
            },
          } as never,
          heartbeatIntervalMs: 30_000,
        },
      }),
    );

    // Real home queue handler: rejects unauthenticated requests (401), serves
    // authenticated peerAuth snapshots & session-scoped eventsAfter transitions.
    const boxQueueGet = (req: Request, peerAuth?: PeerHomeAuthorizedContext) => {
      seenQueuePeerAuths.push(peerAuth);
      return handleConversationQueueGet(req, {
        ...testLocalOperatorDeps,
        canonicalDb: () => box.db,
        env: { NEXUS_WEB_AUTH_MODE: "remote" },
        ...(peerAuth ? { peerAuth } : {}),
        daemonQueueRead: async (input: { eventsAfter?: number }) => {
          if (typeof input.eventsAfter === "number") {
            const after = input.eventsAfter;
            const matching = boxQueueEvents.filter((e) => Number(e.seq) > after);
            const latestSeq = boxQueueEvents.reduce((m, e) => Math.max(m, Number(e.seq)), 7);
            return {
              events: matching,
              nextSeq: latestSeq,
              latestSeq,
              gap: false,
            } as never;
          }
          return boxQueueSnapshot as never;
        },
      } as never);
    };

    // Real CommandQueueHub on box (NOT a stub): rebuilds hydration & eventsAfter GETs internally.
    const boxCommandQueueHub = new CommandQueueHub({
      fetchHandler: async (req: Request) => boxQueueGet(req, undefined),
      commandQueueEventPollMs: 25,
      commandQueueObservationPollMs: 60_000,
      changeBus: null,
    });

    registerPeerSessionHandlers(box.manager, {
      db: () => box.db,
      apiV1: (req: Request, auth: PeerHomeAuthorizedContext) => boxDispatch(req, auth),
      prompt: async () => new Response(JSON.stringify({ ok: true }), { status: 200 }),
      interrupt: async () => new Response(JSON.stringify({ ok: true }), { status: 200 }),
      queue: (req: Request, auth: PeerHomeAuthorizedContext) => boxQueueGet(req, auth),
      commandQueueHub: boxCommandQueueHub,
      pushEvents: box.pushEvents,
      nexusHome: box.folder,
    } as never);

    // Owner link: workstation-a -> agent-box
    const ownerLink = await box.manager.createInboundLink("workstation-a", undefined, "owner");
    await desk.manager.addOutboundLink("agent-box", box.url, ownerLink.token, "owner");
    await waitFor(
      () =>
        desk.manager.currentLinkMode("agent-box") === "owner" &&
        box.manager.currentLinkMode("workstation-a") === "owner",
    );
    await waitFor(async () => {
      const members = await canonicalMembers(desk.db);
      return members.some((m) => m.name === "Vertex@agent-box" && m.sessionId === "s_vertex");
    });

    // Talk link: talk-peer -> agent-box (control)
    const talkLink = await box.manager.createInboundLink("talk-peer", undefined, "talk");
    await talkPeer.manager.addOutboundLink("agent-box", box.url, talkLink.token, "talk");
    await waitFor(
      () =>
        talkPeer.manager.currentLinkMode("agent-box") === "talk" &&
        box.manager.currentLinkMode("talk-peer") === "talk",
    );
    await waitFor(async () => {
      const members = await canonicalMembers(talkPeer.db);
      return members.some((m) => m.name === "Vertex@agent-box" && m.sessionId === "s_vertex");
    });

    // 1. HTTP GET /api/conversation/prompt?node=agent-box works on Owner link, denied on Talk link.
    const ownerQueueRes = await handleConversationQueueGet(
      new Request(
        "http://127.0.0.1/api/conversation/prompt?name=Vertex&agentId=a_vertex&expectedSessionId=s_vertex&node=agent-box",
        {
          headers: { authorization: `Bearer ${TEST_LOCAL_OPERATOR_TOKEN}` },
        },
      ),
      {
        ...testLocalOperatorDeps,
        canonicalDb: () => desk.db,
        peerLinks: () => desk.manager,
        env: { NEXUS_WEB_AUTH_MODE: "local-operator" },
      } as never,
    );
    expect(ownerQueueRes.status).toBe(200);
    const ownerQueueBody = (await ownerQueueRes.json()) as Record<string, unknown>;
    expect(ownerQueueBody.sessionId).toBe("s_vertex");
    expect(ownerQueueBody.turnState).toBe("idle");

    const talkQueueRes = await handleConversationQueueGet(
      new Request(
        "http://127.0.0.1/api/conversation/prompt?name=Vertex&agentId=a_vertex&expectedSessionId=s_vertex&node=agent-box",
        {
          headers: { authorization: `Bearer ${TEST_LOCAL_OPERATOR_TOKEN}` },
        },
      ),
      {
        ...testLocalOperatorDeps,
        canonicalDb: () => talkPeer.db,
        peerLinks: () => talkPeer.manager,
        env: { NEXUS_WEB_AUTH_MODE: "local-operator" },
      } as never,
    );
    expect([403, 501]).toContain(talkQueueRes.status);

    // 2. Attach AG-UI WS server on workstation-a and verify remote session.model, transcript.updated,
    //    queue.snapshot, and command.transition/command.receipt frames arrive over the Owner WS.
    const deskFetch = asLocalOperatorHandler(async (req: Request) => {
      const u = new URL(req.url);
      if (u.pathname === "/api/v1/whoami") {
        return new Response(
          JSON.stringify({
            name: "operator",
            kind: "human",
            tier: "admin",
            principalId: "local-operator",
            sessionId: "local-operator",
          }),
          { status: 200, headers: { "content-type": "application/json" } },
        );
      }
      if (u.pathname === "/api/agui/observe") {
        return observeScoped(req, {
          ...testLocalOperatorDeps,
          canonicalDb: () => desk.db,
          peerLinks: () => desk.manager,
          env: { NEXUS_WEB_AUTH_MODE: "local-operator" },
        });
      }
      return new Response(JSON.stringify({ error: "not_found" }), { status: 404 });
    });

    const wsServer = createServer((_req, res) => {
      res.statusCode = 404;
      res.end();
    });
    const wsHandle = await attachAguiWsUpgrade(wsServer, {
      fetchHandler: deskFetch,
      peerLinkManager: desk.manager,
      pushEvents: desk.pushEvents,
      commandQueueHub: undefined,
      hookDecisions: null,
    });
    await new Promise<void>((resolve) => wsServer.listen(0, "127.0.0.1", () => resolve()));
    const wsPort = (wsServer.address() as AddressInfo).port;
    cleanupFns.push(async () => {
      await wsHandle.close();
      wsServer.closeAllConnections?.();
      await new Promise<void>((resolve) => wsServer.close(() => resolve()));
    });

    const frames: Array<Record<string, unknown>> = [];
    let closeInfo: { code: number; reason: string } | undefined;
    const ws = new WebSocket(
      `ws://127.0.0.1:${wsPort}/api/agui/ws?session=Vertex&agentId=a_vertex&expectedSessionId=s_vertex&node=agent-box`,
      {
        headers: { authorization: `Bearer ${TEST_LOCAL_OPERATOR_TOKEN}` },
      },
    );
    cleanupFns.push(async () => {
      ws.close();
    });
    ws.on("close", (code, reason) => {
      closeInfo = { code, reason: reason.toString("utf8") };
    });
    ws.on("message", (data) => {
      try {
        frames.push(JSON.parse(String(data)) as Record<string, unknown>);
      } catch {
        // ignore
      }
    });

    await waitFor(() => frames.some((f) => f.t === "session.bound") || closeInfo !== undefined);
    expect(closeInfo).toBeUndefined();
    expect(frames.some((f) => f.t === "session.bound")).toBe(true);

    // Remote queue.snapshot arrives automatically on Owner WS connect via real CommandQueueHub.
    await waitFor(
      () =>
        frames.some((f) => f.t === "queue.snapshot" && f.sessionId === "s_vertex") ||
        frames.some((f) => f.t === "queue.err"),
    );
    expect(frames.find((f) => f.t === "queue.err")).toBeUndefined();
    expect(frames.some((f) => f.t === "queue.snapshot" && f.sessionId === "s_vertex")).toBe(true);

    // Subsequent command.transition (completed) for s_vertex arrives via real hub eventsAfter poll
    // and emits command.receipt; an unrelated session event (s_other_secret) MUST NOT leak.
    boxQueueEvents.push(
      {
        seq: 8,
        commandKind: "harness.prompt",
        commandId: "cmd_secret_other",
        clientMessageId: "cm_secret_other",
        sessionId: "s_other_secret",
        callerName: "operator@workstation-a",
        callerSessionId: "peer:link:local-operator",
        callerKind: "human",
        state: "completed",
        revision: 2,
        updatedAt: Date.now(),
      },
      {
        seq: 9,
        commandKind: "harness.prompt",
        commandId: "cmd_hello_1",
        clientMessageId: "cm_hello_1",
        sessionId: "s_vertex",
        callerName: "operator@workstation-a",
        callerSessionId: "peer:link:local-operator",
        callerKind: "human",
        state: "completed",
        revision: 2,
        updatedAt: Date.now(),
      },
    );
    await waitFor(() =>
      frames.some(
        (f) => f.t === "command.transition" && f.commandId === "cmd_hello_1" && f.state === "completed",
      ),
    );
    await waitFor(() =>
      frames.some((f) => f.t === "command.receipt" && f.commandId === "cmd_hello_1"),
    );
    expect(frames.some((f) => f.commandId === "cmd_secret_other")).toBe(false);
    // Every home queue read used the verified delegated peerAuth (never unauthenticated/admin).
    expect(seenQueuePeerAuths.length).toBeGreaterThanOrEqual(2);
    expect(seenQueuePeerAuths.every((auth) => auth?.peerNode === "workstation-a" && auth?.linkMode === "owner")).toBe(true);

    // Remote session.model and transcript.updated push frames arrive over Owner WS.
    box.pushEvents.publishSessionModel({
      t: "session.model",
      agentId: "a_vertex",
      sessionId: "s_vertex",
      runtimeId: "s_vertex",
      reportedActive: {
        kind: "responseReported",
        modelId: "claude-opus-4-6",
        source: "claude.transcript",
        observedAt: Date.now(),
      },
    });
    box.pushEvents.publishTranscriptUpdated({
      agentId: "a_vertex",
      sessionId: "s_vertex",
      seq: 42,
    });

    await waitFor(() =>
      frames.some(
        (f) =>
          f.t === "session.model" &&
          f.agentId === "a_vertex" &&
          f.sessionId === "s_vertex",
      ),
    );
    await waitFor(() =>
      frames.some(
        (f) => f.t === "session.transcript.updated" && f.sessionId === "s_vertex" && f.latestSeq === 42,
      ),
    );
  });
});

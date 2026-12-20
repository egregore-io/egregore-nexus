// @vitest-environment node
import { createServer, type Server } from "node:http";
import { applyGatewayDurableTestSchema } from "@server/store/tests/durableTestSchema";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import type { AddressInfo } from "node:net";
import type { Client } from "@libsql/client";
import { afterEach, describe, expect, it, vi } from "vitest";

import { isLocalOperatorCaller } from "@server/auth/webAuthMode";
import { createGatewayStore } from "@server/store/client";
import { GatewayChangeBus } from "@server/store/changeBus";
import { canonicalMembers } from "@server/read/canonical";
import { Kind, Locality, Tier } from "@shared/types";
import { makeDispatch } from "../../routes/api/v1/$";
import { asLocalOperator, asLocalOperatorHandler, testLocalOperatorDeps } from "../../test/localOperator";
import { handleConversationPromptPost } from "../../routes/api/conversation.prompt";
import { handleConversationInterruptPost } from "../../routes/api/conversation.interrupt";
import { handleConversationSteerPost } from "../../routes/api/conversation.steer";
import { observeScoped } from "../../routes/api/agui.observe";
import {
  handleConversationQueueGet,
  handleConversationQueuePost,
} from "@server/command/sessionQueue";
import { getSessionHitlStatus } from "@server/api/handlers";
import { PeerLinkManager } from "./manager";
import { PEER_WS_PATH } from "./protocol";
import {
  authorizeOriginRemoteSessionCaller,
  PEER_SESSION_RPC_METHODS,
  proxyRemoteSessionEvents,
  registerPeerSessionHandlers,
  resolveRemoteSessionTarget,
  subscribeRemoteAcpRequests,
  type PeerHomeAuthorizedContext,
} from "./sessionProxy";

interface ProxyNode {
  db: Client;
  bus: GatewayChangeBus;
  manager: PeerLinkManager;
  server: Server;
  url: string;
  close: () => Promise<void>;
}

const cleanupNodes: ProxyNode[] = [];

afterEach(async () => {
  while (cleanupNodes.length > 0) {
    const n = cleanupNodes.pop()!;
    await n.close().catch(() => undefined);
  }
});

async function createProxyNode(name: string): Promise<ProxyNode> {
  const folder = await mkdtemp(join(tmpdir(), `nexus-peer-proxy-${name}-`));
  const db = await createGatewayStore({ url: pathToFileURL(join(folder, "peer.sqlite")).href });
  await applyGatewayDurableTestSchema(db);
  const bus = new GatewayChangeBus();
  const manager = new PeerLinkManager({
    db: () => db,
    localNodeName: name,
    nexusHome: folder,
    machineIdReader: () => `test-machine-${folder}`,
    changeBus: bus,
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
  const node: ProxyNode = {
    db,
    bus,
    manager,
    server,
    url: `http://127.0.0.1:${port}`,
    async close() {
      await manager.stop();
      await new Promise<void>((resolve) => server.close(() => resolve()));
      db.close();
      await rm(folder, { recursive: true, force: true });
    },
  };
  cleanupNodes.push(node);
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

describe("Gateway two-node peer session proxy + HITL forwarding", () => {
  it("proxies history, live SSE events, prompt, interrupt, session facts, and permission prompts over the peer link without pre-approving anything", async () => {
    const desk = await createProxyNode("desk");
    const box2 = await createProxyNode("box2");

    // Seed Claude Code running on box2.
    const now = Date.now();
    await box2.db.batch(
      [
        {
          sql: `INSERT INTO identities (agent_id, name, owner, role, tier, metadata_json, updated_at)
                VALUES ('a_box2_claude', 'claude', 'owner', 'agent', 'agent', '{"kind":"local.agent","project":"default"}', ?)`,
          args: [now],
        },
        {
          sql: `INSERT INTO runtime_descriptors
                (runtime_id, agent_id, session_id, harness, mode, backend, cwd, native_resume_key, status, updated_at)
                VALUES ('s_box2_claude', 'a_box2_claude', 's_box2_claude', 'claude', 'headed', 'pty', '/work/repo', NULL, 'online', ?)`,
          args: [now],
        },
      ],
      "write",
    );

    // Home-side fake handlers on box2 simulating the real home Gateway routes + live HookDecisions.
    const receivedPrompts: Array<{ body: Record<string, unknown>; auth: PeerHomeAuthorizedContext }> = [];
    const receivedInterrupts: Array<{ body: Record<string, unknown>; auth: PeerHomeAuthorizedContext }> = [];
    const receivedPermissionResponses: Array<{ requestId: string; body: Record<string, unknown>; auth: PeerHomeAuthorizedContext }> = [];
    const observedHomeAuths: PeerHomeAuthorizedContext[] = [];
    const hookListeners = new Set<{
      onSnapshot?: (frame: unknown) => void;
      onOpen?: (frame: unknown) => void;
      onSettled?: (frame: unknown) => void;
    }>();
    let emitSseChunk: ((text: string) => void) | undefined;
    let closeSse: (() => void) | undefined;

    registerPeerSessionHandlers(box2.manager, {
      db: () => box2.db,
      apiV1: async (req, peerAuth) => {
        observedHomeAuths.push(peerAuth);
        const url = new URL(req.url);
        if (url.pathname === "/api/v1/agent-sessions/s_box2_claude/history") {
          return Response.json(
            {
              entries: [
                { id: "h1", role: "user", text: "hi from earlier" },
                { id: "h2", role: "assistant", text: "ready on box2" },
              ],
              hasMore: false,
            },
            {
              headers: {
                "x-nexus-agent-id": "a_box2_claude",
                "x-nexus-session-id": "s_box2_claude",
                "x-nexus-runtime-id": "s_box2_claude",
              },
            },
          );
        }
        if (url.pathname === "/api/v1/agent-sessions/s_box2_claude/events") {
          const encoder = new TextEncoder();
          const stream = new ReadableStream<Uint8Array>({
            start(ctrl) {
              ctrl.enqueue(encoder.encode('data: {"type":"TEXT_MESSAGE_CONTENT","delta":"hello from box2"}\n\n'));
              emitSseChunk = (text) => ctrl.enqueue(encoder.encode(text));
              closeSse = () => ctrl.close();
            },
          });
          return new Response(stream, {
            status: 200,
            headers: {
              "content-type": "text/event-stream",
              "x-nexus-agent-id": "a_box2_claude",
              "x-nexus-session-id": "s_box2_claude",
              "x-nexus-runtime-id": "s_box2_claude",
            },
          });
        }
        const observedHeaders = {
          "x-nexus-agent-id": "a_box2_claude",
          "x-nexus-session-id": "s_box2_claude",
          "x-nexus-runtime-id": "s_box2_claude",
        };
        if (url.pathname === "/api/v1/sessions/s_box2_claude/models") {
          return Response.json(
            {
              currentModelId: "claude-sonnet-4-6",
              models: [{ id: "claude-sonnet-4-6", name: "Sonnet 4.6" }],
            },
            { headers: observedHeaders },
          );
        }
        if (url.pathname === "/api/v1/sessions/s_box2_claude/config") {
          return Response.json(
            {
              sessionId: "s_box2_claude",
              cwd: "/work/repo",
              configOptions: [{ id: "effort", currentValue: "high" }],
            },
            { headers: observedHeaders },
          );
        }
        if (url.pathname === "/api/v1/sessions/s_box2_claude/acp-requests" && req.method === "GET") {
          return Response.json(
            {
              agentId: "a_box2_claude",
              sessionId: "s_box2_claude",
              runtimeId: "s_box2_claude",
              items: [
                {
                  requestId: "req_bash_1",
                  sessionId: "s_box2_claude",
                  runtimeId: "s_box2_claude",
                  method: "session/request_permission",
                  toolName: "Bash",
                  summary: "Run git status",
                },
              ],
            },
            { headers: observedHeaders },
          );
        }
        const respondMatch = /^\/api\/v1\/sessions\/s_box2_claude\/acp-requests\/([^/]+)\/respond$/.exec(
          url.pathname,
        );
        if (respondMatch && req.method === "POST") {
          const body = (await req.json()) as Record<string, unknown>;
          receivedPermissionResponses.push({ requestId: respondMatch[1]!, body, auth: peerAuth });
          for (const l of hookListeners) {
            l.onSettled?.({
              t: "acp.request.settled",
              sessionId: "s_box2_claude",
              runtimeId: "s_box2_claude",
              requestId: respondMatch[1]!,
              status: "answered",
            });
          }
          return Response.json({ ok: true, requestId: respondMatch[1]! }, { headers: observedHeaders });
        }
        return Response.json({ error: "not_found" }, { status: 404 });
      },
      prompt: async (req, peerAuth) => {
        const body = (await req.json()) as Record<string, unknown>;
        receivedPrompts.push({ body, auth: peerAuth });
        return Response.json(
          { ok: true, receipt: { commandId: "cmd_remote_1", state: "queued" } },
          {
            status: 201,
            headers: {
              "x-nexus-agent-id": peerAuth.target.agentId,
              "x-nexus-session-id": peerAuth.target.sessionId,
              "x-nexus-runtime-id": peerAuth.target.runtimeId,
            },
          },
        );
      },
      interrupt: async (req, peerAuth) => {
        const body = (await req.json()) as Record<string, unknown>;
        receivedInterrupts.push({ body, auth: peerAuth });
        return Response.json(
          { ok: true, result: { interrupted: true } },
          {
            status: 201,
            headers: {
              "x-nexus-agent-id": peerAuth.target.agentId,
              "x-nexus-session-id": peerAuth.target.sessionId,
              "x-nexus-runtime-id": peerAuth.target.runtimeId,
            },
          },
        );
      },
      hookDecisions: () =>
        ({
          subscribe: (
            _sessionId: string,
            callbacks: {
              onSnapshot?: (frame: unknown) => void;
              onOpen?: (frame: unknown) => void;
              onSettled?: (frame: unknown) => void;
            },
          ) => {
            hookListeners.add(callbacks);
            callbacks.onSnapshot?.({
              t: "acp.requests.snapshot",
              sessionId: "s_box2_claude",
              runtimeId: "s_box2_claude",
              items: [
                {
                  requestId: "req_bash_1",
                  sessionId: "s_box2_claude",
                  runtimeId: "s_box2_claude",
                  agentId: "a_box2_claude",
                  method: "session/request_permission",
                },
              ],
            });
            return () => {
              hookListeners.delete(callbacks);
            };
          },
        }) as unknown as import("@server/hookDecisionsClient.mjs").HookDecisionsClient,
    });

    // Pair desk -> box2 as an explicit owner link and wait for claude@box2 to project on desk.
    const { token } = await box2.manager.createInboundLink("desk", undefined, "owner");
    await desk.manager.addOutboundLink("box2", box2.url, token, "owner");
    await waitFor(async () =>
      (await canonicalMembers(desk.db)).some((m) => m.name === "claude@box2" && m.presence === "online"),
    );

    const deskDispatch = asLocalOperator(makeDispatch({
      ...testLocalOperatorDeps,
      db: async () => desk.db,
      canonicalDb: () => desk.db,
      authMode: "local-operator",
      peerLinks: () => desk.manager,
    }));

    // 1. Session history proxies transparently over the peer link.
    const histRes = await deskDispatch(
      new Request(
        "http://127.0.0.1/api/v1/agent-sessions/s_box2_claude/history?agentId=a_box2_claude&expectedSessionId=s_box2_claude&limit=50&node=box2",
      ),
    );
    expect(histRes.status).toBe(200);
    expect(histRes.headers.get("x-nexus-remote-node")).toBe("box2");
    expect(histRes.headers.get("x-nexus-agent-name")).toBe("claude@box2");
    expect(await histRes.json()).toMatchObject({
      entries: [
        { id: "h1", text: "hi from earlier" },
        { id: "h2", text: "ready on box2" },
      ],
    });

    // 2. Session facts (models + config) proxy transparently.
    const modelsRes = await deskDispatch(
      new Request("http://127.0.0.1/api/v1/sessions/s_box2_claude/models?agentId=a_box2_claude&node=box2"),
    );
    expect(modelsRes.status).toBe(200);
    expect(await modelsRes.json()).toMatchObject({ currentModelId: "claude-sonnet-4-6" });

    const configRes = await deskDispatch(
      new Request("http://127.0.0.1/api/v1/sessions/s_box2_claude/config?agentId=a_box2_claude&node=box2"),
    );
    expect(configRes.status).toBe(200);
    expect(await configRes.json()).toMatchObject({ cwd: "/work/repo" });

    // 3. Direct session prompt & Stop/interrupt proxy with unqualified home name (`claude`).
    const promptRes = await asLocalOperatorHandler(handleConversationPromptPost)(
      new Request("http://127.0.0.1/api/conversation/prompt", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          name: "claude@box2",
          agentId: "a_box2_claude",
          expectedSessionId: "s_box2_claude",
          text: "check git status",
          clientMessageId: "cm_1",
        }),
      }),
      {
        env: { NEXUS_WEB_AUTH_MODE: "local-operator" },
        getWriteDb: async () => desk.db,
        canonicalDb: () => desk.db,
        peerLinks: () => desk.manager,
      },
    );
    expect(promptRes.status).toBe(201);
    expect(receivedPrompts).toHaveLength(1);
    expect(receivedPrompts[0]?.body).toMatchObject({
      name: "claude",
      agentId: "a_box2_claude",
      expectedSessionId: "s_box2_claude",
      expectedRuntimeId: "s_box2_claude",
      text: "check git status",
      clientMessageId: "cm_1",
    });
    // Home node MUST preserve delegated non-admin identity — NEVER local-operator!
    expect(isLocalOperatorCaller(receivedPrompts[0]!.auth.caller)).toBe(false);
    expect(receivedPrompts[0]!.auth.caller.tier).toBe(Tier.Agent);
    expect(receivedPrompts[0]!.auth.caller.locality).toBe(Locality.Trusted);
    expect(receivedPrompts[0]!.auth.caller.name).toMatch(/@desk$/);
    expect(receivedPrompts[0]!.auth.caller.principalId).toMatch(/^peer:lnk_[0-9a-f-]+:/);
    expect(receivedPrompts[0]!.auth.caller.sessionId).toMatch(/^peer:lnk_[0-9a-f-]+:/);

    const interruptRes = await asLocalOperatorHandler(handleConversationInterruptPost)(
      new Request("http://127.0.0.1/api/conversation/interrupt", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          name: "claude@box2",
          agentId: "a_box2_claude",
          expectedSessionId: "s_box2_claude",
          clientMessageId: "cm_stop_1",
        }),
      }),
      {
        env: { NEXUS_WEB_AUTH_MODE: "local-operator" },
        getWriteDb: async () => desk.db,
        canonicalDb: () => desk.db,
        peerLinks: () => desk.manager,
      },
    );
    expect(interruptRes.status).toBe(201);
    expect(receivedInterrupts).toHaveLength(1);
    expect(receivedInterrupts[0]?.body).toMatchObject({
      name: "claude",
      agentId: "a_box2_claude",
      expectedSessionId: "s_box2_claude",
      expectedRuntimeId: "s_box2_claude",
      clientMessageId: "cm_stop_1",
    });
    expect(isLocalOperatorCaller(receivedInterrupts[0]!.auth.caller)).toBe(false);

    // 4. Live SSE events stream in real time (both via `/api/v1/agent-sessions/:id/events` and `/api/agui/observe`).
    const sseAbort = new AbortController();
    const sseRes = await asLocalOperatorHandler(observeScoped)(
      new Request("http://127.0.0.1/api/agui/observe?session=claude@box2", {
        signal: sseAbort.signal,
      }),
      {
        canonicalDb: () => desk.db,
        peerLinks: () => desk.manager,
      },
    );
    expect(sseRes.status).toBe(200);
    expect(sseRes.headers.get("content-type")).toContain("text/event-stream");
    expect(sseRes.headers.get("x-nexus-remote-node")).toBe("box2");
    const reader = sseRes.body!.getReader();
    const decoder = new TextDecoder();
    const firstChunk = decoder.decode((await reader.read()).value);
    expect(firstChunk).toContain("hello from box2");
    emitSseChunk?.('data: {"type":"TOOL_CALL_START","toolCallName":"Bash"}\n\n');
    const secondChunk = decoder.decode((await reader.read()).value);
    expect(secondChunk).toContain("TOOL_CALL_START");
    closeSse?.();
    sseAbort.abort();
    await reader.cancel().catch(() => undefined);

    // 5. Permission prompts (HITL): list, live stream, and explicit operator answer (nothing pre-approved!).
    const reqListRes = await deskDispatch(
      new Request("http://127.0.0.1/api/v1/sessions/s_box2_claude/acp-requests?agentId=a_box2_claude&node=box2"),
    );
    expect(reqListRes.status).toBe(200);
    expect(await reqListRes.json()).toMatchObject({
      items: [expect.objectContaining({ requestId: "req_bash_1", toolName: "Bash" })],
    });

    const liveFrames: unknown[] = [];
    const unsubscribe = subscribeRemoteAcpRequests(
      desk.manager,
      { node: "box2", sessionId: "s_box2_claude", agentId: "a_box2_claude", runtimeId: "s_box2_claude" },
      { name: "owner", node: "desk", kind: "human", tier: "admin" },
      (frame) => liveFrames.push(frame),
    );
    await waitFor(() => liveFrames.length >= 1);
    expect(liveFrames[0]).toMatchObject({ t: "acp.requests.snapshot", sessionId: "s_box2_claude" });

    // Malformed answer fails closed locally (400) before crossing the link.
    const badRespond = await deskDispatch(
      new Request("http://127.0.0.1/api/v1/sessions/s_box2_claude/acp-requests/req_bash_1/respond?agentId=a_box2_claude&node=box2", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ runtimeId: "s_box2_claude", method: "bogus" }),
      }),
    );
    expect(badRespond.status).toBe(400);
    expect(receivedPermissionResponses).toHaveLength(0);

    // Explicit operator approval crosses the link and emits settled frame back to the session view.
    const goodRespond = await deskDispatch(
      new Request("http://127.0.0.1/api/v1/sessions/s_box2_claude/acp-requests/req_bash_1/respond?agentId=a_box2_claude&node=box2", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          runtimeId: "s_box2_claude",
          method: "session/request_permission",
          outcome: { outcome: "selected", optionId: "allow_once" },
        }),
      }),
    );
    expect(goodRespond.status).toBe(200);
    expect(receivedPermissionResponses).toHaveLength(1);
    expect(receivedPermissionResponses[0]).toMatchObject({
      requestId: "req_bash_1",
      body: {
        runtimeId: "s_box2_claude",
        method: "session/request_permission",
        outcome: { outcome: "selected", optionId: "allow_once" },
      },
    });
    expect(isLocalOperatorCaller(receivedPermissionResponses[0]!.auth.caller)).toBe(false);
    expect(observedHomeAuths.every((a) => !isLocalOperatorCaller(a.caller) && a.caller.tier === Tier.Agent)).toBe(true);
    await waitFor(() => liveFrames.some((f) => (f as { t?: string }).t === "acp.request.settled"));
    unsubscribe();

    // 6. When peer disconnects, session proxy fails closed with 503 peer_unreachable.
    await box2.manager.stop();
    await waitFor(() => !desk.manager.isPeerConnected("box2"));
    const offlineHist = await deskDispatch(
      new Request(
        "http://127.0.0.1/api/v1/agent-sessions/s_box2_claude/history?agentId=a_box2_claude&expectedSessionId=s_box2_claude&node=box2",
      ),
    );
    expect(offlineHist.status).toBe(503);
    expect(vi.isMockFunction(deskDispatch)).toBe(false);
  });

  it("enforces owner-only origin operator authority, refuses spoofed callers/admin routes/local fallback, refuses runtime lookup misses without synthesizing evidence, and aborts open streams on link removal", async () => {
    const host = await createProxyNode("host");
    const desk = await createProxyNode("desk");
    const now = Date.now();

    await host.db.batch(
      [
        {
          sql: `INSERT INTO identities (agent_id, name, owner, role, tier, metadata_json, updated_at)
                VALUES ('a_live', 'claude-live', 'owner', 'agent', 'agent', '{"kind":"local.agent","project":"default"}', ?)`,
          args: [now],
        },
        {
          sql: `INSERT INTO runtime_descriptors
                (runtime_id, agent_id, session_id, harness, mode, backend, cwd, status, updated_at)
                VALUES ('rt_live_1', 'a_live', 's_live', 'claude', 'headless', 'acp', '/work', 'online', ?)`,
          args: [now],
        },
      ],
      "write",
    );

    const hostDispatch = makeDispatch({
      db: async () => host.db,
      canonicalDb: () => host.db,
      authMode: "remote-human",
      peerLinks: () => host.manager,
    });
    const observedPromptAuths: PeerHomeAuthorizedContext[] = [];
    let omitBindingHeaders = false;
    let sseCancelled = false;

    registerPeerSessionHandlers(host.manager, {
      db: () => host.db,
      apiV1: async (req, peerAuth) => {
        const url = new URL(req.url);
        if (url.pathname.endsWith("/events")) {
          const encoder = new TextEncoder();
          const stream = new ReadableStream<Uint8Array>({
            start(ctrl) {
              ctrl.enqueue(encoder.encode('data: {"type":"TEXT_MESSAGE_CONTENT","delta":"live-chunk-1"}\n\n'));
            },
            cancel() {
              sseCancelled = true;
            },
          });
          return new Response(stream, {
            status: 200,
            headers: {
              "content-type": "text/event-stream",
              "x-nexus-agent-id": peerAuth.target.agentId,
              "x-nexus-session-id": peerAuth.target.sessionId,
              "x-nexus-runtime-id": peerAuth.target.runtimeId,
            },
          });
        }
        if (url.pathname.endsWith("/history")) {
          return Response.json(
            { entries: [{ id: "h1", text: "ok" }], hasMore: false },
            {
              headers: omitBindingHeaders
                ? {}
                : {
                    "x-nexus-agent-id": peerAuth.target.agentId,
                    "x-nexus-session-id": peerAuth.target.sessionId,
                    "x-nexus-runtime-id": peerAuth.target.runtimeId,
                  },
            },
          );
        }
        return hostDispatch(req, peerAuth);
      },
      prompt: async (_req, peerAuth) => {
        observedPromptAuths.push(peerAuth);
        return Response.json(
          { ok: true, callerName: peerAuth.caller.name },
          {
            status: 201,
            headers: {
              "x-nexus-agent-id": peerAuth.target.agentId,
              "x-nexus-session-id": peerAuth.target.sessionId,
              "x-nexus-runtime-id": peerAuth.target.runtimeId,
            },
          },
        );
      },
      interrupt: async (req, peerAuth) =>
        asLocalOperatorHandler(handleConversationInterruptPost)(req, {
          canonicalDb: () => host.db,
          peerAuth,
        }),
    });

    // Pair desk -> host via Owner invite.
    const invite = await host.manager.createInvite({
      node: "desk",
      mode: "owner",
      publicUrl: host.url,
    });
    await desk.manager.acceptInvite({ inviteCode: invite.inviteCode });
    await waitFor(async () =>
      (await canonicalMembers(desk.db)).some((m) => m.name === "claude-live@host" && m.presence === "online"),
    );

    const deskCaller = { name: "owner", node: "desk", kind: "human" as const, tier: "admin" as const };
    const remoteTarget = {
      node: "host",
      agentId: "a_live",
      sessionId: "s_live",
      runtimeId: "rt_live_1",
      remoteName: "claude-live",
      qualifiedName: "claude-live@host",
    };

    // 1. Origin non-owner callers (e.g. local agents or non-admin humans) are DENIED 403 at origin!
    const nonOwnerOriginAgent = {
      id: "agent:a_local_bot",
      agentId: "a_local_bot",
      name: "local-bot",
      project: "default",
      kind: Kind.Agent,
      locality: Locality.Local,
      tier: Tier.Agent,
      sessionId: "s_local_bot",
      runtimeId: "s_local_bot",
    };
    expect(
      authorizeOriginRemoteSessionCaller(nonOwnerOriginAgent, "desk", "session.read"),
    ).toMatchObject({ ok: false, status: 403, code: "forbidden" });
    expect(
      authorizeOriginRemoteSessionCaller(nonOwnerOriginAgent, "desk", "session.prompt"),
    ).toMatchObject({ ok: false, status: 403, code: "forbidden" });
    expect(
      authorizeOriginRemoteSessionCaller(nonOwnerOriginAgent, "desk", "session.hitl"),
    ).toMatchObject({ ok: false, status: 403, code: "forbidden" });

    // 2. Spoofed `caller.node` claiming to be the host itself -> DENIED 403!
    await expect(
      desk.manager.callRpc("host", PEER_SESSION_RPC_METHODS.prompt, {
        caller: { name: "owner", node: "host", kind: "human", tier: "admin" },
        agentId: "a_live",
        sessionId: "s_live",
        expectedSessionId: "s_live",
        text: "impersonate host owner",
      }),
    ).rejects.toMatchObject({ code: "forbidden_caller", status: 403 });

    // 3. Valid prompt carries delegated non-admin identity (`owner@desk`), NEVER local-operator!
    const okPrompt = await desk.manager.callRpc<{ status: number; body: { callerName: string } }>(
      "host",
      PEER_SESSION_RPC_METHODS.prompt,
      {
        caller: deskCaller,
        agentId: "a_live",
        sessionId: "s_live",
        expectedSessionId: "s_live",
        runtimeId: "rt_live_1",
        text: "hello owner link",
      },
    );
    expect(okPrompt.status).toBe(201);
    expect(observedPromptAuths).toHaveLength(1);
    const delegated = observedPromptAuths[0]!.caller;
    expect(delegated.name).toBe("owner@desk");
    expect(delegated.tier).toBe(Tier.Agent);
    expect(delegated.locality).toBe(Locality.Trusted);
    expect(delegated.access).toBe("peer");
    expect(isLocalOperatorCaller(delegated)).toBe(false);

    // 4. Home `hostDispatch(req, peerAuth)` refuses ANY non-session admin route (e.g. POST /api/v1/agents).
    const adminAttempt = await hostDispatch(
      new Request("http://127.0.0.1/api/v1/agents", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ kind: "claude", name: "evil" }),
      }),
      observedPromptAuths[0]!,
    );
    expect(adminAttempt.status).toBe(403);

    // 5. Missing observed binding headers from home handler fail closed 409 (never synthesized).
    omitBindingHeaders = true;
    const deskDispatch = asLocalOperator(makeDispatch({
      ...testLocalOperatorDeps,
      db: async () => desk.db,
      canonicalDb: () => desk.db,
      authMode: "local-operator",
      peerLinks: () => desk.manager,
    }));
    const missingBindingRes = await deskDispatch(
      new Request(
        "http://127.0.0.1/api/v1/agent-sessions/s_live/history?agentId=a_live&expectedSessionId=s_live&node=host",
      ),
    );
    expect(missingBindingRes.status).toBe(409);
    omitBindingHeaders = false;

    // 6. Explicit remote lookup failure (`?node=host` with unknown session) returns 404,
    //    NEVER falling back to a local agent with the same name/session on desk!
    await desk.db.batch(
      [
        {
          sql: `INSERT INTO identities (agent_id, name, owner, role, tier, metadata_json, updated_at)
                VALUES ('a_local_shadow', 'shadow', 'owner', 'agent', 'agent', '{"kind":"local.agent","project":"default"}', ?)`,
          args: [now],
        },
        {
          sql: `INSERT INTO runtime_descriptors
                (runtime_id, agent_id, session_id, harness, mode, backend, cwd, status, updated_at)
                VALUES ('s_shadow', 'a_local_shadow', 's_shadow', 'claude', 'headless', 'acp', '/tmp', 'online', ?)`,
          args: [now],
        },
      ],
      "write",
    );
    const noFallback = await deskDispatch(
      new Request(
        "http://127.0.0.1/api/v1/agent-sessions/s_shadow/history?agentId=a_local_shadow&expectedSessionId=s_shadow&node=host",
      ),
    );
    expect(noFallback.status).toBe(404);

    // 7. Runtime rollover fails closed 409 at prompt/interrupt effect time, AND a runtime lookup miss
    //    (deleted runtime_descriptors row) refuses reads AND HITL with 409 (NO synthesized evidence)!
    await host.db.execute(
      "UPDATE runtime_descriptors SET runtime_id = 'rt_live_2' WHERE agent_id = 'a_live'",
    );
    const stalePeerAuth: PeerHomeAuthorizedContext = {
      peerNode: "desk",
      linkGeneration: host.manager.currentLinkGeneration("desk")!,
      linkMode: "owner",
      operation: "session.prompt",
      caller: delegated,
      target: { agentId: "a_live", sessionId: "s_live", runtimeId: "rt_live_1" },
    };
    const rolledPromptRes = await asLocalOperatorHandler(handleConversationPromptPost)(
      new Request("http://127.0.0.1/api/conversation/prompt", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          name: "claude-live",
          agentId: "a_live",
          expectedSessionId: "s_live",
          expectedRuntimeId: "rt_live_1",
          text: "must fail on runtime rollover",
        }),
      }),
      {
        canonicalDb: () => host.db,
        peerAuth: stalePeerAuth,
      },
    );
    expect(rolledPromptRes.status).toBe(409);

    const rolledInterruptRes = await asLocalOperatorHandler(handleConversationInterruptPost)(
      new Request("http://127.0.0.1/api/conversation/interrupt", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          name: "claude-live",
          agentId: "a_live",
          expectedSessionId: "s_live",
          expectedRuntimeId: "rt_live_1",
        }),
      }),
      {
        canonicalDb: () => host.db,
        peerAuth: { ...stalePeerAuth, operation: "session.interrupt" },
      },
    );
    expect(rolledInterruptRes.status).toBe(409);

    // Runtime witness lookup miss (`runtime_id = ''` or deleted row) MUST refuse (409/404), never synthesize sessionId!
    await host.db.execute("UPDATE runtime_descriptors SET runtime_id = '' WHERE agent_id = 'a_live'");
    await expect(
      desk.manager.callRpc("host", PEER_SESSION_RPC_METHODS.acpRequestsList, {
        caller: deskCaller,
        agentId: "a_live",
        sessionId: "s_live",
      }),
    ).rejects.toMatchObject({ code: "runtime_unavailable", status: 409 });
    await host.db.execute("DELETE FROM runtime_descriptors WHERE agent_id = 'a_live'");
    await expect(
      desk.manager.callRpc("host", PEER_SESSION_RPC_METHODS.acpRequestsList, {
        caller: deskCaller,
        agentId: "a_live",
        sessionId: "s_live",
      }),
    ).rejects.toMatchObject({ status: 404 });

    // Restore runtime row, open live SSE stream, and verify removing the link aborts it immediately.
    await host.db.execute({
      sql: `INSERT INTO runtime_descriptors
            (runtime_id, agent_id, session_id, harness, mode, backend, cwd, status, updated_at)
            VALUES ('rt_live_1', 'a_live', 's_live', 'claude', 'headless', 'acp', '/work', 'online', ?)`,
      args: [now],
    });
    const sseRes = await proxyRemoteSessionEvents(desk.manager, remoteTarget, deskCaller, {});
    expect(sseRes.status).toBe(200);
    const sseReader = sseRes.body!.getReader();
    const first = new TextDecoder().decode((await sseReader.read()).value);
    expect(first).toContain("live-chunk-1");

    await host.manager.removeLink("desk");
    await waitFor(() => sseCancelled);
    const nextRead = await sseReader.read();
    expect(nextRead.done).toBe(true);
  });

  it("isolates colliding local vs peer session namespaces strictly across all HTTP routes and refuses remote steer/queue", async () => {
    const desk = await createProxyNode("desk");
    const box2 = await createProxyNode("box2");
    const box3 = await createProxyNode("box3");
    const now = Date.now();

    const seedAgent = async (db: Client, agentName: string) => {
      await db.batch(
        [
          {
            sql: `INSERT INTO identities (agent_id, name, owner, role, tier, metadata_json, updated_at)
                  VALUES ('a_shared', ?, 'owner', 'agent', 'agent', '{"kind":"local.agent","project":"default"}', ?)`,
            args: [agentName, now],
          },
          {
            sql: `INSERT INTO runtime_descriptors
                  (runtime_id, agent_id, session_id, harness, mode, backend, cwd, status, updated_at)
                  VALUES ('s_shared', 'a_shared', 's_shared', 'claude', 'headless', 'acp', '/work', 'online', ?)`,
            args: [now],
          },
        ],
        "write",
      );
    };

    await seedAgent(desk.db, "shared-local");
    await seedAgent(box2.db, "shared-box2");
    await seedAgent(box3.db, "shared-box3");

    const box2Calls: string[] = [];
    const box3Calls: string[] = [];
    const registerCollidingHome = (node: ProxyNode, tag: string, log: string[]) => {
      registerPeerSessionHandlers(node.manager, {
        db: () => node.db,
        apiV1: async (req, peerAuth) => {
          const path = new URL(req.url).pathname;
          log.push(`apiV1:${path}`);
          const headers = {
            "x-nexus-agent-id": peerAuth.target.agentId,
            "x-nexus-session-id": peerAuth.target.sessionId,
            "x-nexus-runtime-id": peerAuth.target.runtimeId,
          };
          if (path.endsWith("/history")) {
            return Response.json({ entries: [{ id: tag, text: `from-${tag}` }], hasMore: false }, { headers });
          }
          if (path.endsWith("/models")) {
            return Response.json({ currentModelId: `model-${tag}`, models: [] }, { headers });
          }
          if (path.endsWith("/config")) {
            return Response.json({ sessionId: "s_shared", host: tag }, { headers });
          }
          if (path.endsWith("/acp-requests")) {
            return Response.json({ agentId: "a_shared", sessionId: "s_shared", runtimeId: "s_shared", items: [{ requestId: `req-${tag}` }] }, { headers });
          }
          if (path.endsWith("/events")) {
            const encoder = new TextEncoder();
            return new Response(
              new ReadableStream({
                start(ctrl) {
                  ctrl.enqueue(encoder.encode(`data: {"type":"TEXT_MESSAGE_CONTENT","delta":"${tag}"}\n\n`));
                  ctrl.close();
                },
              }),
              { status: 200, headers: { "content-type": "text/event-stream", ...headers } },
            );
          }
          return Response.json({ error: "not_found" }, { status: 404 });
        },
        prompt: async (req, peerAuth) => {
          const body = (await req.json()) as Record<string, unknown>;
          log.push(`prompt:${String(body.text ?? "")}`);
          return Response.json(
            { ok: true, host: tag },
            {
              status: 201,
              headers: {
                "x-nexus-agent-id": peerAuth.target.agentId,
                "x-nexus-session-id": peerAuth.target.sessionId,
                "x-nexus-runtime-id": peerAuth.target.runtimeId,
              },
            },
          );
        },
        interrupt: async (_req, peerAuth) => {
          log.push("interrupt");
          return Response.json(
            { ok: true, host: tag },
            {
              status: 201,
              headers: {
                "x-nexus-agent-id": peerAuth.target.agentId,
                "x-nexus-session-id": peerAuth.target.sessionId,
                "x-nexus-runtime-id": peerAuth.target.runtimeId,
              },
            },
          );
        },
        steer: async (req, peerAuth) => {
          const body = (await req.json()) as Record<string, unknown>;
          log.push(`steer:${String(body.text ?? "")}`);
          return Response.json(
            { ok: true, host: tag },
            {
              status: 201,
              headers: {
                "x-nexus-agent-id": peerAuth.target.agentId,
                "x-nexus-session-id": peerAuth.target.sessionId,
                "x-nexus-runtime-id": peerAuth.target.runtimeId,
              },
            },
          );
        },
        hookDecisions: () =>
          ({
            list: async () => [],
            subscribe: () => () => {},
          }) as unknown as import("@server/hookDecisionsClient.mjs").HookDecisionsClient,
      });
    };

    registerCollidingHome(box2, "box2", box2Calls);
    registerCollidingHome(box3, "box3", box3Calls);

    const { token: tok2 } = await box2.manager.createInboundLink("desk", undefined, "owner");
    const { token: tok3 } = await box3.manager.createInboundLink("desk", undefined, "owner");
    await desk.manager.addOutboundLink("box2", box2.url, tok2, "owner");
    await desk.manager.addOutboundLink("box3", box3.url, tok3, "owner");

    await waitFor(async () => {
      const members = await canonicalMembers(desk.db);
      return (
        members.some((m) => m.name === "shared-box2@box2" && m.presence === "online") &&
        members.some((m) => m.name === "shared-box3@box3" && m.presence === "online")
      );
    });

    // 1. Node-less resolveRemoteSessionTarget ALWAYS returns null even with colliding remote agents.
    expect(
      await resolveRemoteSessionTarget(desk.db, {
        agentId: "a_shared",
        sessionId: "s_shared",
        name: "shared-local",
      }),
    ).toBeNull();
    // Explicit node resolves strictly to that peer (even when a_shared collides across box2, box3, and local).
    expect(
      await resolveRemoteSessionTarget(desk.db, {
        node: "box2",
        agentId: "a_shared",
        sessionId: "s_shared",
      }),
    ).toMatchObject({ target: { node: "box2", agentId: "a_shared", sessionId: "s_shared" } });
    expect(
      await resolveRemoteSessionTarget(desk.db, {
        node: "box3",
        agentId: "a_shared",
        sessionId: "s_shared",
      }),
    ).toMatchObject({ target: { node: "box3", agentId: "a_shared", sessionId: "s_shared" } });

    const localCommandMock = vi.fn(async () => ({
      commandId: "cmd_local",
      status: "pending",
      revision: 1,
      seq: 1,
      sessionId: "s_shared",
    }));
    const localRecording = () => ({
      gateway: "gw_desk",
      status: async () => ({ available: true, sizeBytes: 10 }),
      history: async () => ({ entries: [{ id: "local", text: "from-desk" }], hasMore: false }),
    });
    const localHookDecisions = {
      list: async () => [],
      subscribe: () => () => {},
    } as unknown as import("@server/hookDecisionsClient.mjs").HookDecisionsClient;
    const deskDispatch = asLocalOperator(makeDispatch({
      ...testLocalOperatorDeps,
      db: async () => desk.db,
      canonicalDb: () => desk.db,
      authMode: "local-operator",
      peerLinks: () => desk.manager,
      recording: localRecording,
      hookDecisions: localHookDecisions,
      sessionEvents: { fanout: { subscribe: () => ({ close() {} }) } as never, heartbeatIntervalMs: 10 },
      sessionAcp: {
        state: async () => ({
          version: 1,
          binding: { agentId: "a_shared", runtimeId: "s_shared", sessionId: "s_shared" },
          backend: "acp",
          revision: 1,
          initialize: {},
          session: {
            sessionId: "s_shared",
            models: { currentModelId: "local-model", availableModels: [] },
          },
          methods: [],
        }),
        call: async () => ({ modelSwitch: { requested: { modelId: "local-model" } } }) as never,
      },
    }));

    // 2. Node-less HTTP routes stay strictly LOCAL (zero peer RPCs to box2 or box3).
    const localHist = await deskDispatch(
      new Request("http://127.0.0.1/api/v1/agent-sessions/s_shared/history?agentId=a_shared&expectedSessionId=s_shared"),
    );
    expect(localHist.status).toBe(200);
    expect(localHist.headers.get("x-nexus-remote-node")).toBeNull();
    expect(await localHist.json()).toMatchObject({ entries: [{ id: "local", text: "from-desk" }] });

    const localModels = await deskDispatch(
      new Request("http://127.0.0.1/api/v1/sessions/s_shared/models?agentId=a_shared"),
    );
    expect(localModels.status).toBe(200);
    expect(localModels.headers.get("x-nexus-remote-node")).toBeNull();

    const localAcpReqs = await deskDispatch(
      new Request("http://127.0.0.1/api/v1/sessions/s_shared/acp-requests?agentId=a_shared"),
    );
    expect(localAcpReqs.status).toBe(200);
    expect(localAcpReqs.headers.get("x-nexus-remote-node")).toBeNull();

    const localHitl = await deskDispatch(
      new Request("http://127.0.0.1/api/v1/sessions/s_shared/hitl-status?agentId=a_shared"),
    );
    expect(localHitl.status).toBe(200);

    const localObserveAbort = new AbortController();
    const localObserve = await asLocalOperatorHandler(observeScoped)(
      new Request("http://127.0.0.1/api/agui/observe?agentId=a_shared&expectedSessionId=s_shared", {
        signal: localObserveAbort.signal,
      }),
      { canonicalDb: () => desk.db, peerLinks: () => desk.manager },
    );
    expect(localObserve.status).toBe(200);
    expect(localObserve.headers.get("x-nexus-remote-node")).toBeNull();
    localObserveAbort.abort();
    await localObserve.body?.cancel().catch(() => undefined);

    expect(box2Calls).toHaveLength(0);
    expect(box3Calls).toHaveLength(0);

    // 3. Explicit node=box2 routes strictly to box2 (never local, never box3).
    const box2Hist = await deskDispatch(
      new Request("http://127.0.0.1/api/v1/agent-sessions/s_shared/history?agentId=a_shared&expectedSessionId=s_shared&node=box2"),
    );
    expect(box2Hist.status).toBe(200);
    expect(box2Hist.headers.get("x-nexus-remote-node")).toBe("box2");
    expect(await box2Hist.json()).toMatchObject({ entries: [{ id: "box2", text: "from-box2" }] });

    const box2Hitl = await deskDispatch(
      new Request("http://127.0.0.1/api/v1/sessions/s_shared/hitl-status?agentId=a_shared&node=box2"),
    );
    expect(box2Hitl.status).toBe(200);

    const box2Prompt = await asLocalOperatorHandler(handleConversationPromptPost)(
      new Request("http://127.0.0.1/api/conversation/prompt", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          node: "box2",
          agentId: "a_shared",
          expectedSessionId: "s_shared",
          text: "/model opus",
        }),
      }),
      {
        env: { NEXUS_WEB_AUTH_MODE: "local-operator" },
        getWriteDb: async () => desk.db,
        canonicalDb: () => desk.db,
        peerLinks: () => desk.manager,
        dispatchAcp: async () => {
          throw new Error("must not run local /acp for remote /model prompt");
        },
        commandIngress: { submit: localCommandMock } as never,
      },
    );
    expect(box2Prompt.status).toBe(201);
    expect(box2Calls).toContain("prompt:/model opus");
    expect(box3Calls).toHaveLength(0);
    expect(localCommandMock).not.toHaveBeenCalled();

    const box2Interrupt = await asLocalOperatorHandler(handleConversationInterruptPost)(
      new Request("http://127.0.0.1/api/conversation/interrupt", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          node: "box2",
          agentId: "a_shared",
          expectedSessionId: "s_shared",
          clientMessageId: "cm_int_box2",
        }),
      }),
      {
        env: { NEXUS_WEB_AUTH_MODE: "local-operator" },
        getWriteDb: async () => desk.db,
        canonicalDb: () => desk.db,
        peerLinks: () => desk.manager,
      },
    );
    expect(box2Interrupt.status).toBe(201);
    expect(box2Calls).toContain("interrupt");
    expect(box3Calls).toHaveLength(0);

    // 4. Invalid/empty/unknown/duplicate node fails 400/404/503 without falling back to local!
    for (const badQuery of ["node=unknown", "node=", "node=box2&node=box3"]) {
      const badHist = await deskDispatch(
        new Request(`http://127.0.0.1/api/v1/agent-sessions/s_shared/history?agentId=a_shared&expectedSessionId=s_shared&${badQuery}`),
      );
      expect([400, 404]).toContain(badHist.status);
      const badModels = await deskDispatch(
        new Request(`http://127.0.0.1/api/v1/sessions/s_shared/models?agentId=a_shared&${badQuery}`),
      );
      expect([400, 404]).toContain(badModels.status);
      const badObserve = await asLocalOperatorHandler(observeScoped)(
        new Request(`http://127.0.0.1/api/agui/observe?agentId=a_shared&expectedSessionId=s_shared&${badQuery}`),
        { canonicalDb: () => desk.db, peerLinks: () => desk.manager },
      );
      expect([400, 404]).toContain(badObserve.status);
      const badHitl = await deskDispatch(
        new Request(`http://127.0.0.1/api/v1/sessions/s_shared/hitl-status?agentId=a_shared&${badQuery}`),
      );
      expect(badHitl.status).toBe(badQuery === "node=unknown" ? 404 : 400);
    }

    // Remote hint with unavailable canonicalDb or peerLinks returns 503 (never falls back to local).
    const unavailObserve = await asLocalOperatorHandler(observeScoped)(
      new Request("http://127.0.0.1/api/agui/observe?session=shared-box2@box2"),
      {},
    );
    expect(unavailObserve.status).toBe(503);
    const unavailPrompt = await asLocalOperatorHandler(handleConversationPromptPost)(
      new Request("http://127.0.0.1/api/conversation/prompt", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ name: "shared-box2@box2", text: "hi" }),
      }),
      {
        env: { NEXUS_WEB_AUTH_MODE: "local-operator" },
        getWriteDb: async () => desk.db,
        canonicalDb: async () => {
          throw new Error("canonical db down");
        },
      },
    );
    expect(unavailPrompt.status).toBe(503);
    const unavailInterrupt = await asLocalOperatorHandler(handleConversationInterruptPost)(
      new Request("http://127.0.0.1/api/conversation/interrupt", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ name: "shared-box2@box2" }),
      }),
      {
        env: { NEXUS_WEB_AUTH_MODE: "local-operator" },
        getWriteDb: async () => desk.db,
        canonicalDb: async () => {
          throw new Error("canonical db down");
        },
      },
    );
    expect(unavailInterrupt.status).toBe(503);
    const unavailHitl = await getSessionHitlStatus({
      deps: { canonicalDb: () => desk.db, peerLinks: () => undefined } as never,
      params: { id: "s_shared" },
      req: { query: { node: "" } } as never,
    });
    expect(unavailHitl.status).toBe(503);

    // 5. T-1084: Remote steer proxies strictly to the addressed peer (never local or box3) and
    // fails closed with 503 when canonicalDb is unavailable; SessionQueue still refuses remote targets.
    const steerRemote = await asLocalOperatorHandler(handleConversationSteerPost)(
      new Request("http://127.0.0.1/api/conversation/steer", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          node: "box2",
          agentId: "a_shared",
          expectedSessionId: "s_shared",
          text: "steer remote",
        }),
      }),
      {
        env: { NEXUS_WEB_AUTH_MODE: "local-operator" },
        getWriteDb: async () => desk.db,
        canonicalDb: () => desk.db,
        peerLinks: () => desk.manager,
        commandIngress: { submit: localCommandMock } as never,
      },
    );
    expect(steerRemote.status).toBe(201);
    expect(box2Calls).toContain("steer:steer remote");
    expect(box3Calls).toHaveLength(0);
    expect(localCommandMock).not.toHaveBeenCalled();

    const steerQualified = await asLocalOperatorHandler(handleConversationSteerPost)(
      new Request("http://127.0.0.1/api/conversation/steer", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ name: "shared-box2@box2", text: "steer qualified" }),
      }),
      {
        env: { NEXUS_WEB_AUTH_MODE: "local-operator" },
        getWriteDb: async () => desk.db,
        canonicalDb: () => desk.db,
        peerLinks: () => desk.manager,
        commandIngress: { submit: localCommandMock } as never,
      },
    );
    expect(steerQualified.status).toBe(201);
    expect(box2Calls).toContain("steer:steer qualified");
    expect(box3Calls).toHaveLength(0);

    const unavailSteer = await asLocalOperatorHandler(handleConversationSteerPost)(
      new Request("http://127.0.0.1/api/conversation/steer", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ name: "shared-box2@box2", text: "steer unavail" }),
      }),
      {
        env: { NEXUS_WEB_AUTH_MODE: "local-operator" },
        getWriteDb: async () => desk.db,
        canonicalDb: async () => {
          throw new Error("canonical db down");
        },
      },
    );
    expect(unavailSteer.status).toBe(503);

    const queueGetRemote = await handleConversationQueueGet(
      new Request("http://127.0.0.1/api/conversation/prompt?agentId=a_shared&expectedSessionId=s_shared&node=box2"),
      { env: { NEXUS_WEB_AUTH_MODE: "local-operator" }, getWriteDb: async () => desk.db },
    );
    expect(queueGetRemote.status).toBe(501);

    const queuePostRemote = await asLocalOperatorHandler(handleConversationQueuePost)(
      new Request("http://127.0.0.1/api/conversation/prompt", {
        method: "PATCH",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          node: "box2",
          agentId: "a_shared",
          expectedSessionId: "s_shared",
          action: "cancel",
          commandId: "cmd_1",
          expectedRevision: 1,
          clientMutationId: "mut_1",
        }),
      }),
      { env: { NEXUS_WEB_AUTH_MODE: "local-operator" }, getWriteDb: async () => desk.db },
    );
    expect(queuePostRemote.status).toBe(501);
  });
});

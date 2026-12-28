// @vitest-environment node
import { createServer, type Server } from "node:http";
import { applyGatewayDurableTestSchema, seedTestIdentity, seedTestRuntime } from "@server/store/tests/durableTestSchema";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import type { AddressInfo } from "node:net";
import type { Client } from "@libsql/client";
import { afterEach, describe, expect, it } from "vitest";

import {
  LOCAL_BUS_BRIDGE_SESSION_ID,
  LOCAL_CLIENT_KEY_HEADER,
  LOCAL_IPC_TOKEN_HEADER,
} from "@server/auth/requestIdentity";
import { isLocalOperatorCaller } from "@server/auth/webAuthMode";
import type { CommandIntentSender, GatewayCallerIdentity } from "@server/api/http";
import { COMMAND_KINDS } from "@server/command/ingress";
import type { ResolvedLocalCaller } from "@server/daemon/ipc";
import { initSchema as initConversationSchema } from "@server/conversation/store";
import { GatewayChangeBus } from "@server/store/changeBus";
import { createGatewayStore } from "@server/store/client";
import { Kind, Tier, type SendRequest } from "@shared/types";
import { makeDispatch } from "../../routes/api/v1/$";
import { asLocalOperator, testLocalOperatorDeps } from "../../test/localOperator";
import { PeerBusBridge } from "./busBridge";
import { PeerLinkManager } from "./manager";
import { PEER_WS_PATH } from "./protocol";
import { bindPeerDmDelivery } from "./store";

interface McpNodeHarness {
  name: string;
  ipcToken: string;
  db: Client;
  authDb: Client;
  bus: GatewayChangeBus;
  manager: PeerLinkManager;
  bridge: PeerBusBridge;
  dispatch: (req: Request) => Promise<Response>;
  localCallers: Map<string, ResolvedLocalCaller>;
  receivedDms: Array<{
    toAgentId?: string;
    toName?: string;
    body: string;
    caller?: GatewayCallerIdentity;
    metadata?: Record<string, unknown>;
  }>;
  server: Server;
  url: string;
  close: () => Promise<void>;
}

const harnesses: McpNodeHarness[] = [];

afterEach(async () => {
  while (harnesses.length > 0) {
    await harnesses.pop()!.close().catch(() => undefined);
  }
});

async function createNode(
  name: string,
  authMode: "local" | "remote" = "local",
  options: { allowTalkMode?: boolean } = {},
): Promise<McpNodeHarness> {
  const folder = await mkdtemp(join(tmpdir(), `nexus-mcp-dm-${name}-`));
  const db = await createGatewayStore({ url: pathToFileURL(join(folder, "gateway.sqlite")).href });
  await applyGatewayDurableTestSchema(db);
  const authDb = await createGatewayStore({ url: pathToFileURL(join(folder, "auth.sqlite")).href });
  await applyGatewayDurableTestSchema(authDb);
  await initConversationSchema(authDb);
  const bus = new GatewayChangeBus();
  const ipcToken = `ipc-boot-${name}-secret`;
  const localCallers = new Map<string, ResolvedLocalCaller>();
  const receivedDms: McpNodeHarness["receivedDms"] = [];
  let msgSeq = 0;

  const manager = new PeerLinkManager({
    db: () => db,
    localNodeName: name,
    nexusHome: folder,
    machineIdReader: () => `test-machine-${folder}`,
    ...(options.allowTalkMode !== undefined ? { allowTalkMode: options.allowTalkMode } : {}),
    changeBus: bus,
    reconnectInitialMs: 50,
    reconnectMaxMs: 120,
    pingIntervalMs: 5_000,
    rosterDebounceMs: 15,
  });
  await manager.start();

  const commands: CommandIntentSender = {
    async submit<T>(kind: string, params: unknown, caller?: GatewayCallerIdentity): Promise<T> {
      if (kind === COMMAND_KINDS.messagePostSend) {
        const req = params as SendRequest;
        if (req.to.verb === "dm") {
          msgSeq += 1;
          const messageId = `m_${name}_${msgSeq}`;
          receivedDms.push({
            toAgentId: req.to.agentId,
            toName: req.to.name,
            body: req.body,
            caller,
            metadata: req.metadata as Record<string, unknown> | undefined,
          });
          return { messageId } as T;
        }
      }
      throw new Error(`unexpected command in test harness: ${kind}`);
    },
  };

  const bridge = new PeerBusBridge({
    db: () => db,
    manager,
    commands,
    changeBus: bus,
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

  const rawDispatch = makeDispatch({
    ...(authMode === "local" ? testLocalOperatorDeps : {}),
    db: async () => authDb,
    canonicalDb: () => db,
    authMode,
    commands,
    messagePost: {
      send: (req, caller, opts) =>
        commands.submit(COMMAND_KINDS.messagePostSend, req, caller, opts),
    },
    peerLinks: () => manager,
    peerBus: () => bridge,
    verifyLocalIpcToken: async (presented) => presented === ipcToken,
    resolveLocalClientKey: async (clientKey) => localCallers.get(clientKey) ?? null,
  });
  // The local operator (Lens, the CLI) sends its daemon token; remote mode has no local operator.
  const dispatch = authMode === "local" ? asLocalOperator(rawDispatch) : rawDispatch;

  const harness: McpNodeHarness = {
    name,
    ipcToken,
    db,
    authDb,
    bus,
    manager,
    bridge,
    dispatch,
    localCallers,
    receivedDms,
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
  node: McpNodeHarness,
  agentId: string,
  name: string,
  clientKey: string,
  harness = "claude",
): Promise<void> {
  const sessionId = `s_${agentId}`;
  await seedTestIdentity(node.db, {
    agentId, name, tier: "agent",
    metadataJson: JSON.stringify({ kind: "agent", defaultHarness: harness }),
  });
  await seedTestRuntime(node.db, {
    runtimeId: sessionId, agentId, sessionId, harness, mode: "headless", backend: "acp", cwd: "/tmp", status: "online",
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
}

async function waitFor(predicate: () => Promise<boolean>, timeoutMs = 4_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((r) => setTimeout(r, 25));
  }
  throw new Error(`timed out after ${timeoutMs}ms`);
}

describe("Agent-to-agent name@node DM over local-IPC Gateway border", () => {
  it("delivers bidirectional agent DMs with verified sender identity, blocks spoofing/admin escalation, and fails closed offline", async () => {
    const desk = await createNode("desk", "remote");
    const box2 = await createNode("box2", "remote");

    await seedLocalAgent(desk, "a_alpha", "alpha", "ck_alpha");
    await seedLocalAgent(box2, "a_box2_claude", "claude", "ck_box2_claude");

    const { token } = await box2.manager.createInboundLink("desk", undefined, "owner");
    await desk.manager.addOutboundLink("box2", box2.url, token, "owner");

    await waitFor(async () => desk.manager.isPeerConnected("box2") && box2.manager.isPeerConnected("desk"));
    await waitFor(async () => {
      const res = await desk.dispatch(
        new Request("http://127.0.0.1/api/v1/members?includeOffline=true", {
          headers: {
            [LOCAL_IPC_TOKEN_HEADER]: desk.ipcToken,
            [LOCAL_CLIENT_KEY_HEADER]: "ck_alpha",
          },
        }),
      );
      if (res.status !== 200) return false;
      const rows = (await res.json()) as Array<{ name: string; remote?: boolean }>;
      return rows.some((m) => m.name === "claude@box2" && m.remote === true);
    });

    // 1. Spoofed / unauthenticated agent headers are rejected 401.
    const spoofRes = await desk.dispatch(
      new Request("http://127.0.0.1/api/v1/messages", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          [LOCAL_CLIENT_KEY_HEADER]: "ck_alpha",
        },
        body: JSON.stringify({ to: { verb: "dm", name: "claude@box2" }, body: "spoofed" }),
      }),
    );
    expect(spoofRes.status).toBe(401);
    expect(box2.receivedDms).toHaveLength(0);

    // 2. Local-IPC headers are rejected 401 at auth on non-bus routes.
    for (const [method, path, body] of [
      ["GET", "/api/v1/links", undefined],
      ["POST", "/api/v1/auth/operator-token", { name: "alpha", scopes: ["admin:*"] }],
      ["POST", "/api/v1/auth/tokens", { scopes: ["admin:*"] }],
      ["POST", "/api/v1/agents", { kind: "claude", name: "rogue" }],
    ] as const) {
      const denied = await desk.dispatch(
        new Request(`http://127.0.0.1${path}`, {
          method,
          headers: {
            "content-type": "application/json",
            [LOCAL_IPC_TOKEN_HEADER]: desk.ipcToken,
            [LOCAL_CLIENT_KEY_HEADER]: "ck_alpha",
          },
          ...(body ? { body: JSON.stringify(body) } : {}),
        }),
      );
      expect(denied.status).toBe(401);
    }

    // 3. Authenticated agent alpha on desk DMs claude@box2.
    const sendRes = await desk.dispatch(
      new Request("http://127.0.0.1/api/v1/messages", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "idempotency-key": "mcp:alpha:dm-1",
          [LOCAL_IPC_TOKEN_HEADER]: desk.ipcToken,
          [LOCAL_CLIENT_KEY_HEADER]: "ck_alpha",
        },
        body: JSON.stringify({
          to: { verb: "dm", name: "claude@box2" },
          body: "can you check the build on box2?",
          summary: "build check",
        }),
      }),
    );
    expect(sendRes.status).toBe(201);
    const sendAck = (await sendRes.json()) as { messageId: string };
    expect(sendAck.messageId).toBeTruthy();

    expect(box2.receivedDms).toHaveLength(1);
    expect(box2.receivedDms[0]).toMatchObject({
      toAgentId: "a_box2_claude",
      body: "can you check the build on box2?",
      caller: {
        name: "alpha@desk",
        kind: Kind.Agent,
        access: "peer",
      },
      metadata: {
        peer: {
          originNode: "desk",
          fromName: "alpha",
          fromQualified: "alpha@desk",
          fromAgentId: "a_alpha",
        },
      },
    });
    const wireDeliveryId = (
      box2.receivedDms[0]?.metadata as { peer?: { deliveryId?: string } } | undefined
    )?.peer?.deliveryId;
    expect(wireDeliveryId).toMatch(/^dm_[0-9a-f]{32}$/);
    expect(wireDeliveryId).not.toContain("ck_alpha");
    expect(wireDeliveryId).not.toContain("mcp:alpha:dm-1");

    // 4. Symmetric reply: claude on box2 DMs alpha@desk.
    const replyRes = await box2.dispatch(
      new Request("http://127.0.0.1/api/v1/messages", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "idempotency-key": "mcp:claude:dm-1",
          [LOCAL_IPC_TOKEN_HEADER]: box2.ipcToken,
          [LOCAL_CLIENT_KEY_HEADER]: "ck_box2_claude",
        },
        body: JSON.stringify({
          to: { verb: "dm", name: "alpha@desk" },
          body: "build is green on box2",
        }),
      }),
    );
    expect(replyRes.status).toBe(201);
    expect(desk.receivedDms).toHaveLength(1);
    expect(desk.receivedDms[0]).toMatchObject({
      toAgentId: "a_alpha",
      body: "build is green on box2",
      caller: {
        name: "claude@box2",
        kind: Kind.Agent,
        access: "peer",
      },
      metadata: {
        peer: {
          originNode: "box2",
          fromName: "claude",
          fromQualified: "claude@box2",
          fromAgentId: "a_box2_claude",
        },
      },
    });

    // 5. Offline peer DM: stop box2, DM queues store-and-forward (201 waiting_for_peer) with origin row.
    await box2.manager.stop();
    await waitFor(async () => !desk.manager.isPeerConnected("box2"));

    const offlineRes = await desk.dispatch(
      new Request("http://127.0.0.1/api/v1/messages", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "idempotency-key": "mcp:alpha:dm-offline",
          [LOCAL_IPC_TOKEN_HEADER]: desk.ipcToken,
          [LOCAL_CLIENT_KEY_HEADER]: "ck_alpha",
        },
        body: JSON.stringify({
          to: { verb: "dm", name: "claude@box2" },
          body: "queued while peer offline",
        }),
      }),
    );
    expect(offlineRes.status).toBe(201);
    await expect(offlineRes.json()).resolves.toMatchObject({
      queued: true,
      deliveryStatus: "waiting_for_peer",
    });
  });

  it("enforces Talk-only visibility and preserves agent kind for standalone MCP agents", async () => {
    const host = await createNode("owner-host", "local", { allowTalkMode: true });
    const peer = await createNode("dana-box", "local", { allowTalkMode: true });

    await seedLocalAgent(host, "a_shared", "shared-bot", "ck_shared");
    await seedLocalAgent(host, "a_private", "private-bot", "ck_private");
    // Standalone MCP agent on Dana's node with no durable agentId row (kind = "agent").
    peer.localCallers.set("mcp:dana-helper", {
      agentId: null,
      name: "dana-helper",
      project: "default",
      sessionId: "s_mcp_dana_helper",
      kind: "agent",
      locality: "local",
      tier: "agent",
    });

    const invite = await host.manager.createInvite({
      publicUrl: host.url,
      mode: "talk",
      expiresInMs: 60_000,
    });
    expect(invite.inviteCode).toBeTruthy();
    await peer.manager.acceptInvite({ inviteCode: invite.inviteCode! });
    await waitFor(async () =>
      (await host.manager.listLinks()).some((l) => l.node === "dana-box" && l.status === "connected"),
    );

    await host.manager.approveLink("dana-box");
    await waitFor(async () => host.manager.isPeerConnected("dana-box") && peer.manager.isPeerConnected("owner-host"));
    const visibility = await host.dispatch(new Request("http://127.0.0.1/api/v1/links/dana-box/visibility", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ visibility: "a_shared" }),
    }));
    expect(visibility.status).toBe(200);
    await waitFor(async () => {
      const res = await peer.dispatch(
        new Request("http://127.0.0.1/api/v1/members?includeOffline=true", {
          headers: {
            [LOCAL_IPC_TOKEN_HEADER]: peer.ipcToken,
            [LOCAL_CLIENT_KEY_HEADER]: "mcp:dana-helper",
          },
        }),
      );
      const rows = (await res.json()) as Array<{ name: string }>;
      return rows.some((m) => m.name === "shared-bot@owner-host");
    });

    // Visible agent DM succeeds and preserves kind = agent even without fromAgentId.
    const allowed = await peer.dispatch(
      new Request("http://127.0.0.1/api/v1/messages", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "idempotency-key": "mcp:dana-helper:dm-1",
          [LOCAL_IPC_TOKEN_HEADER]: peer.ipcToken,
          [LOCAL_CLIENT_KEY_HEADER]: "mcp:dana-helper",
        },
        body: JSON.stringify({
          to: { verb: "dm", name: "shared-bot@owner-host" },
          body: "hello from dana-helper",
        }),
      }),
    );
    expect(allowed.status).toBe(201);
    expect(host.receivedDms).toHaveLength(1);
    expect(host.receivedDms[0]).toMatchObject({
      toAgentId: "a_shared",
      body: "hello from dana-helper",
      caller: {
        name: "dana-helper@dana-box",
        kind: Kind.Agent,
        access: "peer",
      },
      metadata: {
        peer: {
          originNode: "dana-box",
          fromName: "dana-helper",
          fromQualified: "dana-helper@dana-box",
        },
      },
    });

    // Hidden local agent on host is indistinguishable from a missing recipient.
    const denied = await peer.dispatch(
      new Request("http://127.0.0.1/api/v1/messages", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "idempotency-key": "mcp:dana-helper:dm-2",
          [LOCAL_IPC_TOKEN_HEADER]: peer.ipcToken,
          [LOCAL_CLIENT_KEY_HEADER]: "mcp:dana-helper",
        },
        body: JSON.stringify({
          to: { verb: "dm", name: "private-bot@owner-host" },
          body: "should be refused",
        }),
      }),
    );
    expect(denied.status).toBe(404);
    expect(await denied.json()).toEqual({ error: { code: "dm_target_not_found", message: "recipient not found" } });
    expect(host.receivedDms).toHaveLength(1);

    // Even in local authMode, local-IPC headers on non-bus routes reject 401 at auth.
    for (const [method, path, body] of [
      ["GET", "/api/v1/links", undefined],
      ["POST", "/api/v1/auth/operator-token", { name: "operator", scopes: ["admin:*"] }],
      ["POST", "/api/v1/auth/tokens", { scopes: ["admin:*"] }],
      ["POST", "/api/v1/agents", { kind: "claude", name: "rogue" }],
    ] as const) {
      const extraHeaderCases: Record<string, string>[] = [
        { [LOCAL_IPC_TOKEN_HEADER]: host.ipcToken, [LOCAL_CLIENT_KEY_HEADER]: "ck_shared" },
        { [LOCAL_IPC_TOKEN_HEADER]: host.ipcToken },
      ];
      for (const extraHeaders of extraHeaderCases) {
        const res = await host.dispatch(
          new Request(`http://127.0.0.1${path}`, {
            method,
            headers: {
              "content-type": "application/json",
              ...extraHeaders,
            },
            ...(body ? { body: JSON.stringify(body) } : {}),
          }),
        );
        expect(res.status).toBe(401);
      }
    }

    // Token-only local-IPC caller on a bus route is non-admin local-bus-cli (never Tier.Admin / local-operator).
    const tokenOnlyDm = await host.dispatch(
      new Request("http://127.0.0.1/api/v1/messages", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          [LOCAL_IPC_TOKEN_HEADER]: host.ipcToken,
        },
        body: JSON.stringify({
          to: { verb: "dm", name: "shared-bot" },
          body: "from cli human",
        }),
      }),
    );
    expect(tokenOnlyDm.status).toBe(201);
    expect(host.receivedDms).toHaveLength(2);
    const cliCaller = host.receivedDms[1]?.caller;
    expect(cliCaller).toBeDefined();
    expect(cliCaller?.tier).toBe(Tier.Agent);
    expect(cliCaller?.tier).not.toBe(Tier.Admin);
    expect(cliCaller?.sessionId).toBe(LOCAL_BUS_BRIDGE_SESSION_ID);
    expect(isLocalOperatorCaller(cliCaller)).toBe(false);
  });

  it("freezes recipient on idempotent DM retry after remote agent replacement", async () => {
    const desk = await createNode("desk", "remote");
    const box2 = await createNode("box2", "remote");

    await seedLocalAgent(desk, "a_alpha", "alpha", "ck_alpha");
    await seedLocalAgent(box2, "a_box2_claude", "claude", "ck_box2_claude");

    const { token } = await box2.manager.createInboundLink("desk", undefined, "owner");
    await desk.manager.addOutboundLink("box2", box2.url, token, "owner");

    await waitFor(async () => desk.manager.isPeerConnected("box2") && box2.manager.isPeerConnected("desk"));
    await waitFor(async () => {
      const res = await desk.dispatch(
        new Request("http://127.0.0.1/api/v1/members?includeOffline=true", {
          headers: {
            [LOCAL_IPC_TOKEN_HEADER]: desk.ipcToken,
            [LOCAL_CLIENT_KEY_HEADER]: "ck_alpha",
          },
        }),
      );
      if (res.status !== 200) return false;
      const rows = (await res.json()) as Array<{ name: string; remote?: boolean }>;
      return rows.some((m) => m.name === "claude@box2" && m.remote === true);
    });

    const sendRes = await desk.dispatch(
      new Request("http://127.0.0.1/api/v1/messages", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "idempotency-key": "mcp:alpha:dm-1",
          [LOCAL_IPC_TOKEN_HEADER]: desk.ipcToken,
          [LOCAL_CLIENT_KEY_HEADER]: "ck_alpha",
        },
        body: JSON.stringify({
          to: { verb: "dm", name: "claude@box2" },
          body: "initial dm to claude",
        }),
      }),
    );
    expect(sendRes.status).toBe(201);
    const originalAck = (await sendRes.json()) as { messageId: string };
    expect(originalAck.messageId).toBeTruthy();
    expect(box2.receivedDms).toHaveLength(1);
    expect(box2.receivedDms[0]?.toAgentId).toBe("a_box2_claude");

    // Replace claude@box2 with a brand-new agent_id on both box2 and desk's projected roster.
    await box2.db.execute({
      sql: "DELETE FROM core_shared_runtime_status_v1 WHERE agent_id = ?",
      args: ["a_box2_claude"],
    });
    await box2.db.execute({
      sql: "DELETE FROM core_shared_sessions_v1 WHERE agent_id = ?",
      args: ["a_box2_claude"],
    });
    await box2.db.execute({
      sql: "DELETE FROM identities_directory_v1 WHERE agent_id = ?",
      args: ["a_box2_claude"],
    });
    await box2.db.execute({
      sql: "DELETE FROM identities_metadata_v1 WHERE agent_id = ?",
      args: ["a_box2_claude"],
    });
    await seedLocalAgent(box2, "a_box2_claude_v2", "claude", "ck_box2_claude_v2");
    await desk.db.execute({
      sql: `UPDATE gateway_peer_remote_agents
            SET agent_id = ?, session_id = ?, runtime_id = ?
            WHERE node_name = 'box2' AND agent_id = ?`,
      args: ["a_box2_claude_v2", "s_a_box2_claude_v2", "s_a_box2_claude_v2", "a_box2_claude"],
    });

    // Retry the exact same POST /api/v1/messages with Idempotency-Key: "mcp:alpha:dm-1".
    const retryRes = await desk.dispatch(
      new Request("http://127.0.0.1/api/v1/messages", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "idempotency-key": "mcp:alpha:dm-1",
          [LOCAL_IPC_TOKEN_HEADER]: desk.ipcToken,
          [LOCAL_CLIENT_KEY_HEADER]: "ck_alpha",
        },
        body: JSON.stringify({
          to: { verb: "dm", name: "claude@box2" },
          body: "initial dm to claude",
        }),
      }),
    );
    expect(retryRes.status).toBe(201);
    const retryAck = (await retryRes.json()) as { messageId: string };
    expect(retryAck.messageId).toBe(originalAck.messageId);
    expect(box2.receivedDms).toHaveLength(1);
  });

  it("requires positive exact agent binding for idempotent remote DMs, replays confirmed stale-ID retries, and repairs origin history before ack", async () => {
    const desk = await createNode("desk", "remote");
    const box2 = await createNode("box2", "remote");

    await seedLocalAgent(desk, "a_alpha", "alpha", "ck_alpha");
    await seedLocalAgent(box2, "a_box2_claude", "claude", "ck_box2_claude");

    const { token } = await box2.manager.createInboundLink("desk", undefined, "owner");
    await desk.manager.addOutboundLink("box2", box2.url, token, "owner");
    await waitFor(async () => desk.manager.isPeerConnected("box2") && box2.manager.isPeerConnected("desk"));
    await waitFor(async () => {
      const rows = await desk.db.execute(
        "SELECT 1 FROM gateway_peer_remote_agents WHERE node_name = 'box2' AND agent_id = 'a_box2_claude'",
      );
      return rows.rows.length === 1;
    });

    // 1. Unprojected qualified target with idempotency key refuses 404 without binding null or sending RPC.
    const unprojectedRes = await desk.dispatch(
      new Request("http://127.0.0.1/api/v1/messages", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "idempotency-key": "mcp:alpha:dm-unprojected",
          [LOCAL_IPC_TOKEN_HEADER]: desk.ipcToken,
          [LOCAL_CLIENT_KEY_HEADER]: "ck_alpha",
        },
        body: JSON.stringify({
          to: { verb: "dm", name: "ghost@box2" },
          body: "must refuse unprojected",
        }),
      }),
    );
    expect(unprojectedRes.status).toBe(404);
    expect(box2.receivedDms).toHaveLength(0);
    expect((await desk.db.execute("SELECT 1 FROM gateway_peer_dm_deliveries")).rows).toHaveLength(0);

    // 2. Uncertain retry (bound to a_box2_claude with remote_message_id = NULL) refuses 409 after replacement.
    await desk.dispatch(
      new Request("http://127.0.0.1/api/v1/messages", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "idempotency-key": "mcp:alpha:dm-confirmed-1",
          [LOCAL_IPC_TOKEN_HEADER]: desk.ipcToken,
          [LOCAL_CLIENT_KEY_HEADER]: "ck_alpha",
        },
        body: JSON.stringify({
          to: { verb: "dm", agentId: "a_box2_claude", name: "claude@box2" },
          body: "confirmed explicit id",
        }),
      }),
    ).then(async (res) => {
      expect(res.status).toBe(201);
      const ack = (await res.json()) as { messageId: string };

      // Origin canonical bus_messages row MUST already be committed alongside receipt.
      const originRows = await desk.db.execute({
        sql: "SELECT message_id, to_agent_id FROM gateway_peer_messages WHERE message_id = ?",
        args: [ack.messageId],
      });
      expect(originRows.rows).toHaveLength(1);
      expect(originRows.rows[0]?.to_agent_id).toBe("a_box2_claude");

      // Simulate missing origin row (e.g. partial crash recovery) -> retry repairs bus_messages BEFORE returning 201!
      await desk.db.execute({
        sql: "DELETE FROM gateway_peer_messages WHERE message_id = ?",
        args: [ack.messageId],
      });
      const repairedRetry = await desk.dispatch(
        new Request("http://127.0.0.1/api/v1/messages", {
          method: "POST",
          headers: {
            "content-type": "application/json",
            "idempotency-key": "mcp:alpha:dm-confirmed-1",
            [LOCAL_IPC_TOKEN_HEADER]: desk.ipcToken,
            [LOCAL_CLIENT_KEY_HEADER]: "ck_alpha",
          },
          body: JSON.stringify({
            to: { verb: "dm", agentId: "a_box2_claude", name: "claude@box2" },
            body: "confirmed explicit id",
          }),
        }),
      );
      expect(repairedRetry.status).toBe(201);
      expect(((await repairedRetry.json()) as { messageId: string }).messageId).toBe(ack.messageId);
      const afterRepair = await desk.db.execute({
        sql: "SELECT 1 FROM gateway_peer_messages WHERE message_id = ?",
        args: [ack.messageId],
      });
      expect(afterRepair.rows).toHaveLength(1);

      // Seed an uncertain delivery bound to a_box2_claude before replacing claude@box2 with v2.
      const uncertainKey = "mcp:alpha:dm-uncertain-1";
      const { createHash } = await import("node:crypto");
      const uncertainDeliveryId = `dm_${createHash("sha256")
        .update("desk\0a_alpha\0" + uncertainKey, "utf8")
        .digest("hex")
        .slice(0, 32)}`;
      await bindPeerDmDelivery(desk.db, {
        originNode: "desk",
        deliveryId: uncertainDeliveryId,
        callerKey: "a_alpha",
        peerNode: "box2",
        targetName: "claude",
        targetAgentId: "a_box2_claude",
        localMessageId: "peer_dm_out_desk_" + uncertainDeliveryId,
      });

      // Replace a_box2_claude with a_box2_claude_v2 on both nodes.
      await box2.db.execute("DELETE FROM core_shared_runtime_status_v1 WHERE agent_id = 'a_box2_claude'");
      await box2.db.execute("DELETE FROM core_shared_sessions_v1 WHERE agent_id = 'a_box2_claude'");
      await box2.db.execute("DELETE FROM identities_directory_v1 WHERE agent_id = 'a_box2_claude'");
      await box2.db.execute("DELETE FROM identities_metadata_v1 WHERE agent_id = 'a_box2_claude'");
      await seedLocalAgent(box2, "a_box2_claude_v2", "claude", "ck_box2_claude_v2");
      await desk.db.execute({
        sql: `UPDATE gateway_peer_remote_agents
              SET agent_id = ?, session_id = ?, runtime_id = ?
              WHERE node_name = 'box2' AND agent_id = ?`,
        args: ["a_box2_claude_v2", "s_a_box2_claude_v2", "s_a_box2_claude_v2", "a_box2_claude"],
      });

      // Confirmed retry using the now-stale explicit agentId MUST replay 201 (not 404!).
      const staleExplicitRetry = await desk.dispatch(
        new Request("http://127.0.0.1/api/v1/messages", {
          method: "POST",
          headers: {
            "content-type": "application/json",
            "idempotency-key": "mcp:alpha:dm-confirmed-1",
            [LOCAL_IPC_TOKEN_HEADER]: desk.ipcToken,
            [LOCAL_CLIENT_KEY_HEADER]: "ck_alpha",
          },
          body: JSON.stringify({
            to: { verb: "dm", agentId: "a_box2_claude", name: "claude@box2" },
            body: "confirmed explicit id",
          }),
        }),
      );
      expect(staleExplicitRetry.status).toBe(201);
      expect(((await staleExplicitRetry.json()) as { messageId: string }).messageId).toBe(ack.messageId);

      // Uncertain retry by name@node MUST refuse 409 and never retarget a_box2_claude_v2.
      const uncertainRetry = await desk.dispatch(
        new Request("http://127.0.0.1/api/v1/messages", {
          method: "POST",
          headers: {
            "content-type": "application/json",
            "idempotency-key": uncertainKey,
            [LOCAL_IPC_TOKEN_HEADER]: desk.ipcToken,
            [LOCAL_CLIENT_KEY_HEADER]: "ck_alpha",
          },
          body: JSON.stringify({
            to: { verb: "dm", name: "claude@box2" },
            body: "uncertain retry must fail closed",
          }),
        }),
      );
      expect(uncertainRetry.status).toBe(409);
      expect(box2.receivedDms).toHaveLength(1);
    });
  });
});

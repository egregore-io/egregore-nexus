import { generateKeyPairSync } from "node:crypto";
import { applyGatewayDurableTestSchema } from "@server/store/tests/durableTestSchema";
import { createServer, type Server } from "node:http";
import { createServer as createNetServer, type AddressInfo, type Socket } from "node:net";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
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
import { handleConversationSteerPost } from "../../routes/api/conversation.steer";
import { handleConversationCompactPost } from "../../routes/api/conversation.compact";
import { attachAguiWsUpgrade } from "@server/agui/ws.mjs";
import { PeerLinkManager } from "./manager";
import { PEER_WS_PATH } from "./protocol";
import {
  registerPeerSessionHandlers,
  syncOwnerCredentialsWithPeer,
} from "./sessionProxy";
import { normalizeAndValidateDevicePublicKey } from "@server/devices/crypto";
import { listOwnerDevices } from "@server/devices/store";

interface ParityNode {
  folder: string;
  db: Client;
  bus: GatewayChangeBus;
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

async function createNode(name: string, opts?: { allowTalkMode?: boolean }): Promise<ParityNode> {
  const folder = await mkdtemp(join(tmpdir(), `nexus-t1084-${name}-`));
  const db = await createGatewayStore({ url: pathToFileURL(join(folder, "peer.sqlite")).href });
  await applyGatewayDurableTestSchema(db);
  const bus = new GatewayChangeBus();
  const manager = new PeerLinkManager({
    db: () => db,
    localNodeName: name,
    nexusHome: folder,
    machineIdReader: () => `test-machine-${folder}`,
    changeBus: bus,
    allowTalkMode: opts?.allowTalkMode ?? true,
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
  const node: ParityNode = {
    folder,
    db,
    bus,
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

function encodeTerminalFrame(kind: number, payload: Buffer): Buffer {
  const header = Buffer.alloc(5);
  header.writeUInt8(kind, 0);
  header.writeUInt32BE(payload.length, 1);
  return Buffer.concat([header, payload]);
}

async function startFakeTerminalSocket(nexusHome: string, sessionId: string) {
  const sockPath = join(nexusHome, `nexus-terminal-${sessionId}.sock`);
  const token = `tok_${sessionId}`;
  const receivedInputs: Buffer[] = [];
  const receivedResizes: Array<{ cols: number; rows: number }> = [];
  const sockets = new Set<Socket>();

  const netServer = createNetServer((conn) => {
    sockets.add(conn);
    conn.on("close", () => sockets.delete(conn));
    let buf = Buffer.alloc(0);
    let authed = false;
    conn.on("data", (chunk) => {
      buf = Buffer.concat([buf, chunk]);
      while (buf.length >= 5) {
        const kind = buf.readUInt8(0);
        const len = buf.readUInt32BE(1);
        if (buf.length < 5 + len) break;
        const payload = buf.subarray(5, 5 + len);
        buf = buf.subarray(5 + len);
        if (!authed) {
          if (kind === 0x01 && payload.toString("utf8") === token) {
            authed = true;
            conn.write(encodeTerminalFrame(0x10, Buffer.from(sessionId, "utf8")));
            conn.write(encodeTerminalFrame(0x11, Buffer.from("welcome to box PTY\r\n", "utf8")));
          } else {
            conn.write(encodeTerminalFrame(0x7f, Buffer.from("unauthorized", "utf8")));
            conn.end();
          }
          continue;
        }
        if (kind === 0x02) {
          receivedInputs.push(Buffer.from(payload));
          conn.write(encodeTerminalFrame(0x11, Buffer.concat([Buffer.from("echo:"), payload])));
        } else if (kind === 0x03 && payload.length === 4) {
          receivedResizes.push({ cols: payload.readUInt16BE(0), rows: payload.readUInt16BE(2) });
        }
      }
    });
  });

  await new Promise<void>((resolve) => netServer.listen(sockPath, () => resolve()));
  const manifestDir = join(nexusHome, "terminal-endpoints");
  await mkdir(manifestDir, { recursive: true });
  await writeFile(
    join(manifestDir, `${sessionId}.json`),
    JSON.stringify({ session_id: sessionId, path: sockPath, token }),
  );
  cleanupFns.push(async () => {
    for (const s of sockets) s.destroy();
    await new Promise<void>((resolve) => netServer.close(() => resolve()));
  });

  return { sockPath, token, receivedInputs, receivedResizes };
}

async function seedRemoteAgent(db: Client, agentId: string, name: string, sessionId: string) {
  const now = Date.now();
  await db.batch(
    [
      {
        sql: `INSERT INTO identities (agent_id, name, owner, role, tier, metadata_json, updated_at)
              VALUES (?, ?, 'owner', 'agent', 'agent', '{"kind":"local.agent","project":"default"}', ?)`,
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

describe("Owner-peer parity: switch-mode, steer/compact, lifecycle, and interactive terminal WS", () => {
  it("proxies switch-mode, steer, compact, and lifecycle over Owner links while denying Talk links", async () => {
    const desk = await createNode("desk");
    const box = await createNode("box");
    const talkPeer = await createNode("talker");

    await seedRemoteAgent(box.db, "a_box_claude", "claude", "s_box_claude");

    const boxDispatch = asLocalOperator(makeDispatch({
      ...testLocalOperatorDeps,
      db: async () => box.db,
      canonicalDb: () => box.db,
      authMode: "local-operator",
      commands: {
        submit: (async (kind: string, params: unknown) => {
          const p = (params ?? {}) as Record<string, unknown>;
          if (kind === "harness.switch_mode") {
            return {
              sessionId: String(p.sessionId ?? "s_box_claude"),
              agentId: "a_box_claude",
              name: "claude",
              headless: Boolean(p.headless),
              transport: p.headless ? "acp" : "pty",
              nativeSessionId: "nat_1",
              attachCommand: "nexus attach claude",
              switched: true,
            };
          }
          if (kind === "admin.spawn") {
            return {
              agentId: "a_box_new",
              sessionId: "s_box_new",
              name: String(p.name ?? "worker"),
              status: "spawned",
            };
          }
          if (kind === "admin.remove") {
            return { name: String(p.name ?? "claude"), status: "removed" };
          }
          if (kind === "harness.revive") {
            return { sessionId: String(p.sessionId ?? "s_box_claude"), status: "revived" };
          }
          return { ok: true, kind, params };
        }) as unknown as <T = unknown>(kind: string, req: unknown) => Promise<T>,
      },
    }));

    registerPeerSessionHandlers(box.manager, {
      db: () => box.db,
      apiV1: (req, peerAuth) => boxDispatch(req, peerAuth),
      prompt: async () => Response.json({ ok: true }, { status: 201 }),
      interrupt: async () => Response.json({ ok: true, result: { interrupted: true } }, { status: 201 }),
    });

    const ownerLink = await box.manager.createInboundLink("desk", undefined, "owner");
    await desk.manager.addOutboundLink("box", box.url, ownerLink.token, "owner");
    await waitFor(async () =>
      (await canonicalMembers(desk.db)).some((m) => m.name === "claude@box" && m.presence === "online"),
    );

    const talkLink = await box.manager.createInboundLink("talker", undefined, "talk");
    await talkPeer.manager.addOutboundLink("box", box.url, talkLink.token, "talk");
    await waitFor(async () =>
      (await canonicalMembers(talkPeer.db)).some((m) => m.name === "claude@box" && m.presence === "online"),
    );

    const deskDispatch = asLocalOperator(makeDispatch({
      ...testLocalOperatorDeps,
      db: async () => desk.db,
      canonicalDb: () => desk.db,
      authMode: "local-operator",
      peerLinks: () => desk.manager,
    }));
    const talkDispatch = asLocalOperator(makeDispatch({
      ...testLocalOperatorDeps,
      db: async () => talkPeer.db,
      canonicalDb: () => talkPeer.db,
      authMode: "local-operator",
      peerLinks: () => talkPeer.manager,
    }));

    // 1. POST /api/v1/sessions/:sessionId/switch-mode (Owner = 200, Talk = 403)
    const switchRes = await deskDispatch(
      new Request("http://127.0.0.1/api/v1/sessions/s_box_claude/switch-mode", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ mode: "headless", agentId: "a_box_claude", node: "box" }),
      }),
    );
    expect(switchRes.status).toBe(200);
    expect(await switchRes.json()).toMatchObject({
      ok: true,
      sessionId: "s_box_claude",
      agentId: "a_box_claude",
      mode: "headless",
      transportMode: "acp",
    });

    const talkSwitchRes = await talkDispatch(
      new Request("http://127.0.0.1/api/v1/sessions/s_box_claude/switch-mode", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ mode: "headless", agentId: "a_box_claude", node: "box" }),
      }),
    );
    expect(talkSwitchRes.status).toBe(403);

    // 2. POST /api/v1/agents/:agentId/lifecycle + GET status (Owner = 202 + 200, Talk = 403)
    const lifecyclePost = await deskDispatch(
      new Request("http://127.0.0.1/api/v1/agents/a_box_claude/lifecycle", {
        method: "POST",
        headers: { "content-type": "application/json", "idempotency-key": "idem-t1084-1" },
        body: JSON.stringify({ sessionId: "s_box_claude", action: "stop", node: "box" }),
      }),
    );
    expect(lifecyclePost.status).toBe(202);
    const receipt = (await lifecyclePost.json()) as { commandId: string; status: string; sessionId?: string };
    expect(receipt.commandId).toBeTruthy();
    expect(receipt.sessionId).toBe("s_box_claude");

    const lifecycleGet = await deskDispatch(
      new Request(
        `http://127.0.0.1/api/v1/agents/a_box_claude/lifecycle/${encodeURIComponent(receipt.commandId)}?sessionId=s_box_claude&node=box`,
      ),
    );
    expect(lifecycleGet.status).toBe(200);
    expect(await lifecycleGet.json()).toMatchObject({
      commandId: receipt.commandId,
      agentId: "a_box_claude",
      sessionId: "s_box_claude",
      action: "stop",
    });

    const talkLifecyclePost = await talkDispatch(
      new Request("http://127.0.0.1/api/v1/agents/a_box_claude/lifecycle", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ sessionId: "s_box_claude", action: "stop", node: "box" }),
      }),
    );
    expect(talkLifecyclePost.status).toBe(403);

    // 3. Remote POST /api/v1/agents (spawn) and DELETE /api/v1/agents/:id?kill=1&node=box
    const spawnRes = await deskDispatch(
      new Request("http://127.0.0.1/api/v1/agents", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ kind: "claude", name: "worker", cwd: "/tmp", node: "box" }),
      }),
    );
    expect(spawnRes.status).toBe(201);

    const deleteRes = await deskDispatch(
      new Request("http://127.0.0.1/api/v1/agents/a_box_claude?kill=1&node=box", {
        method: "DELETE",
      }),
    );
    expect(deleteRes.status).toBe(200);

    // 4. Remote steer & compact (Owner = 201, Talk = 403)
    const steerRes = await asLocalOperatorHandler(handleConversationSteerPost)(
      new Request("http://127.0.0.1/api/conversation/steer", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          name: "claude@box",
          agentId: "a_box_claude",
          expectedSessionId: "s_box_claude",
          node: "box",
          text: "steer remote turn",
        }),
      }),
      {
        canonicalDb: () => desk.db,
        peerLinks: () => desk.manager,
        env: { ...process.env, NEXUS_WEB_AUTH: "local-operator" },
      },
    );
    expect(steerRes.status).toBe(201);

    const talkSteerRes = await asLocalOperatorHandler(handleConversationSteerPost)(
      new Request("http://127.0.0.1/api/conversation/steer", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          name: "claude@box",
          agentId: "a_box_claude",
          expectedSessionId: "s_box_claude",
          node: "box",
          text: "steer denied on talk",
        }),
      }),
      {
        canonicalDb: () => talkPeer.db,
        peerLinks: () => talkPeer.manager,
        env: { ...process.env, NEXUS_WEB_AUTH: "local-operator" },
      },
    );
    expect(talkSteerRes.status).toBe(403);

    const compactRes = await asLocalOperatorHandler(handleConversationCompactPost)(
      new Request("http://127.0.0.1/api/conversation/compact", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          name: "claude@box",
          agentId: "a_box_claude",
          expectedSessionId: "s_box_claude",
          node: "box",
        }),
      }),
      {
        canonicalDb: () => desk.db,
        peerLinks: () => desk.manager,
        env: { ...process.env, NEXUS_WEB_AUTH: "local-operator" },
      },
    );
    expect(compactRes.status).toBe(201);

    const talkCompactRes = await asLocalOperatorHandler(handleConversationCompactPost)(
      new Request("http://127.0.0.1/api/conversation/compact", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          name: "claude@box",
          agentId: "a_box_claude",
          expectedSessionId: "s_box_claude",
          node: "box",
        }),
      }),
      {
        canonicalDb: () => talkPeer.db,
        peerLinks: () => talkPeer.manager,
        env: { ...process.env, NEXUS_WEB_AUTH: "local-operator" },
      },
    );
    expect(talkCompactRes.status).toBe(403);
  });

  it("bridges interactive headed terminal WS over Owner peer link to remote terminal_socket.rs and denies Talk links", async () => {
    const desk = await createNode("desk");
    const box = await createNode("box");
    const talkPeer = await createNode("talker");

    await seedRemoteAgent(box.db, "a_box_term", "claude", "s_box_term");
    const fakeTerm = await startFakeTerminalSocket(box.folder, "s_box_term");

    registerPeerSessionHandlers(box.manager, {
      db: () => box.db,
      apiV1: async () => Response.json({ ok: true }),
      prompt: async () => Response.json({ ok: true }, { status: 201 }),
      interrupt: async () => Response.json({ ok: true, result: { interrupted: true } }, { status: 201 }),
    });

    const ownerLink = await box.manager.createInboundLink("desk", undefined, "owner");
    await desk.manager.addOutboundLink("box", box.url, ownerLink.token, "owner");
    await waitFor(async () =>
      (await canonicalMembers(desk.db)).some((m) => m.name === "claude@box" && m.presence === "online"),
    );

    const talkLink = await box.manager.createInboundLink("talker", undefined, "talk");
    await talkPeer.manager.addOutboundLink("box", box.url, talkLink.token, "talk");
    await waitFor(async () =>
      (await canonicalMembers(talkPeer.db)).some((m) => m.name === "claude@box" && m.presence === "online"),
    );

    // Mount WS upgrade server on desk & talker for /api/v1/agent-sessions/:id/terminal
    const deskWsServer = createServer((_req, res) => {
      res.statusCode = 404;
      res.end();
    });
    const deskWss = await attachAguiWsUpgrade(deskWsServer, {
      peerLinkManager: desk.manager,
      canonicalDb: () => desk.db,
      authMode: "local-operator",
      verifyLocalOperatorToken: testLocalOperatorDeps.verifyLocalOperatorToken,
    });
    await new Promise<void>((resolve) => deskWsServer.listen(0, "127.0.0.1", () => resolve()));
    const deskWsPort = (deskWsServer.address() as AddressInfo).port;
    cleanupFns.push(async () => {
      await deskWss.shutdown().catch(() => undefined);
      deskWsServer.closeAllConnections?.();
      await new Promise<void>((resolve) => deskWsServer.close(() => resolve()));
    });

    const ws = new WebSocket(
      `ws://127.0.0.1:${deskWsPort}/api/v1/agent-sessions/s_box_term/terminal?node=box&agentId=a_box_term`,
      { headers: { "x-nexus-operator-token": TEST_LOCAL_OPERATOR_TOKEN } },
    );
    cleanupFns.push(async () => {
      try { ws.terminate(); } catch {}
    });
    const frames: Array<Record<string, unknown>> = [];
    ws.on("message", (raw) => {
      frames.push(JSON.parse(String(raw)) as Record<string, unknown>);
    });

    await new Promise<void>((resolve, reject) => {
      ws.once("open", () => resolve());
      ws.once("error", reject);
      ws.once("close", (code, reason) => reject(new Error(`closed early: ${code} ${reason.toString()}`)));
    });

    await waitFor(() => frames.some((f) => f.t === "hello"));
    expect(frames.find((f) => f.t === "hello")).toMatchObject({
      t: "hello",
      sessionId: "s_box_term",
    });

    await waitFor(() =>
      frames.some(
        (f) => f.t === "output" && Buffer.from(String(f.chunk ?? ""), "base64").toString("utf8").includes("welcome to box PTY"),
      ),
    );

    // Send interactive typing + resize
    ws.send(JSON.stringify({ t: "resize", cols: 120, rows: 40 }));
    ws.send(JSON.stringify({ t: "input", chunk: Buffer.from("ls -la\r", "utf8").toString("base64") }));

    await waitFor(() =>
      frames.some(
        (f) => f.t === "output" && Buffer.from(String(f.chunk ?? ""), "base64").toString("utf8").includes("echo:ls -la\r"),
      ),
    );
    expect(fakeTerm.receivedInputs.map((b) => b.toString("utf8"))).toContain("ls -la\r");
    expect(fakeTerm.receivedResizes).toContainEqual({ cols: 120, rows: 40 });

    ws.send(JSON.stringify({ t: "detach" }));
    await new Promise<void>((resolve) => ws.once("close", () => resolve()));

    // Talk link must be denied (403)
    const talkWsServer = createServer((_req, res) => {
      res.statusCode = 404;
      res.end();
    });
    const talkWss = await attachAguiWsUpgrade(talkWsServer, {
      peerLinkManager: talkPeer.manager,
      canonicalDb: () => talkPeer.db,
      authMode: "local-operator",
      verifyLocalOperatorToken: testLocalOperatorDeps.verifyLocalOperatorToken,
    });
    await new Promise<void>((resolve) => talkWsServer.listen(0, "127.0.0.1", () => resolve()));
    const talkWsPort = (talkWsServer.address() as AddressInfo).port;
    cleanupFns.push(async () => {
      await talkWss.shutdown().catch(() => undefined);
      talkWsServer.closeAllConnections?.();
      await new Promise<void>((resolve) => talkWsServer.close(() => resolve()));
    });

    const talkOutcome = await new Promise<{ status?: number; closeCode?: number; errorFrame?: Record<string, unknown> }>((resolve) => {
      const tws = new WebSocket(
        `ws://127.0.0.1:${talkWsPort}/api/v1/agent-sessions/s_box_term/terminal?node=box&agentId=a_box_term`,
        { headers: { "x-nexus-operator-token": TEST_LOCAL_OPERATOR_TOKEN } },
      );
      tws.once("unexpected-response", (_req, res) => resolve({ status: res.statusCode }));
      tws.on("message", (raw) => {
        const msg = JSON.parse(String(raw)) as Record<string, unknown>;
        if (msg.t === "error") resolve({ errorFrame: msg });
      });
      tws.once("close", (code) => resolve({ closeCode: code }));
      tws.once("error", () => {});
    });
    expect(
      talkOutcome.status === 403 ||
        talkOutcome.closeCode === 4403 ||
        talkOutcome.errorFrame?.t === "error",
    ).toBe(true);
  });

  it("replicates owner passkey credentials and revocations peer-to-peer over Owner links while denying Talk links", async () => {
    const desk = await createNode("desk");
    const box = await createNode("box");
    const talkPeer = await createNode("talker");

    registerPeerSessionHandlers(box.manager, {
      db: () => box.db,
      apiV1: async () => Response.json({ ok: true }),
      prompt: async () => Response.json({ ok: true }, { status: 201 }),
      interrupt: async () => Response.json({ ok: true }, { status: 201 }),
    });

    const ownerLink = await box.manager.createInboundLink("desk", undefined, "owner");
    await desk.manager.addOutboundLink("box", box.url, ownerLink.token, "owner");
    await waitFor(async () =>
      (await desk.manager.listLinks()).some((l) => l.node === "box" && l.status === "connected"),
    );

    const talkLink = await box.manager.createInboundLink("talker", undefined, "talk");
    await talkPeer.manager.addOutboundLink("box", box.url, talkLink.token, "talk");
    await waitFor(async () =>
      (await talkPeer.manager.listLinks()).some((l) => l.node === "box" && l.status === "connected"),
    );

    // Register one EC P-256 passkey credential locally on desk.
    const { publicKey } = generateKeyPairSync("ec", { namedCurve: "P-256" });
    const spkiB64 = (publicKey.export({ type: "spki", format: "der" }) as Buffer).toString("base64");
    const { spkiB64: normalizedSpki } = normalizeAndValidateDevicePublicKey("webauthn_es256", spkiB64);
    const now = Date.now();
    await desk.db.execute({
      sql: `INSERT INTO owner_devices (
        device_id, label, device_kind, auth_kind, public_key_spki_b64,
        credential_id, key_epoch, grant_revision,
        status, resources_json, operate_expires_at,
        created_at, approved_at, last_seen_at, revoked_at, revoked_reason
      ) VALUES ('dev_owner_iphone', 'Owner iPhone', 'phone', 'webauthn_es256', ?, 'cred_1', 1, 1, 'active', '{"agentIds":[],"threadIds":[],"projectIds":[]}', NULL, ?, ?, NULL, NULL, NULL)`,
      args: [normalizedSpki, now, now],
    });
    for (const scope of ["read", "message", "operate"]) {
      await desk.db.execute({
        sql: `INSERT INTO device_grants (device_id, scope, granted_at, updated_at) VALUES ('dev_owner_iphone', ?, ?, ?)`,
        args: [scope, now, now],
      });
    }

    const deskCaller = { name: "owner", node: "desk", kind: "human" as const, tier: "admin" as const };
    const firstSync = await syncOwnerCredentialsWithPeer(desk.manager, "box", deskCaller, desk.db);
    expect(firstSync.appliedRemote).toBe(1);

    const boxDevices = await listOwnerDevices(box.db);
    expect(boxDevices).toHaveLength(1);
    expect(boxDevices[0]).toMatchObject({
      deviceId: "dev_owner_iphone",
      label: "Owner iPhone",
      status: "active",
      credentialId: "cred_1",
      keyEpoch: 1,
      grantRevision: 1,
    });

    // Seed an active device session on box, then revoke on desk and replicate.
    await box.db.execute({
      sql: `INSERT INTO device_sessions (
        session_id, token_hash, device_id, key_epoch, policy_revision,
        expires_at, revoked_at, created_at, last_seen_at, last_activity_at
      ) VALUES ('dvs_box_1', 'hash_1', 'dev_owner_iphone', 1, 1, ?, NULL, ?, ?, ?)`,
      args: [now + 3_600_000, now, now, now],
    });

    await desk.db.execute({
      sql: `UPDATE owner_devices SET status = 'revoked', grant_revision = 2, revoked_at = ?, revoked_reason = 'lost_phone' WHERE device_id = 'dev_owner_iphone'`,
      args: [now + 10],
    });
    const revokeSync = await syncOwnerCredentialsWithPeer(desk.manager, "box", deskCaller, desk.db);
    expect(revokeSync.appliedRemote).toBe(1);

    const boxAfterRevoke = await listOwnerDevices(box.db);
    expect(boxAfterRevoke[0]?.status).toBe("revoked");
    const sessAfter = await box.db.execute(`SELECT revoked_at FROM device_sessions WHERE session_id = 'dvs_box_1'`);
    expect(sessAfter.rows[0]?.revoked_at).not.toBeNull();

    // Talk peer MUST be denied owner credential sync (403).
    await expect(
      syncOwnerCredentialsWithPeer(
        talkPeer.manager,
        "box",
        { name: "bravo", node: "talker", kind: "human", tier: "admin" },
        talkPeer.db,
      ),
    ).rejects.toMatchObject({ code: "forbidden", status: 403 });
  });

  it("terminal socket buffers early input/resize behind FRAME_AUTH, forwards FRAME_RESIZE, validates base64/dims, and revocation tombstone is permanent", async () => {
    const {
      connectLocalTerminalSocket,
      decodeStrictBase64,
      validateTerminalDimensions,
    } = await import("../terminal/bridge");
    const { mergeReplicatedOwnerDevices } = await import("../devices/replication");
    const { DeviceSessionHub } = await import("../devices/sessionHub");

    // P1-3: strict base64 + bounded finite terminal dimensions
    expect(decodeStrictBase64("not!!valid*b64")).toBeNull();
    expect(decodeStrictBase64("a".repeat(400_000))).toBeNull();
    expect(decodeStrictBase64(Buffer.from("ok").toString("base64"))?.toString("utf8")).toBe("ok");
    expect(validateTerminalDimensions(Number.NaN, 24)).toBeNull();
    expect(validateTerminalDimensions(Number.POSITIVE_INFINITY, 24)).toBeNull();
    expect(validateTerminalDimensions(0, 24)).toBeNull();
    expect(validateTerminalDimensions(70_000, 24)).toBeNull();
    expect(validateTerminalDimensions(120, 40)).toEqual({ cols: 120, rows: 40 });

    // P1-2 + P1-4: early sendInput/sendResize before connect must arrive STRICTLY AFTER FRAME_AUTH,
    // and incoming FRAME_RESIZE (0x03) from terminal_socket.rs must invoke onResize(cols, rows).
    const sockDir = await mkdtemp(join(tmpdir(), "t1084-r2-term-"));
    const sockPath = join(sockDir, "s_r2.sock");
    const token = "tok_r2_auth_first";
    await writeFile(
      join(sockDir, "s_r2.json"),
      JSON.stringify({ session_id: "s_r2", path: sockPath, token }),
    );
    const receivedFrames: Array<{ kind: number; payload: Buffer }> = [];
    const server = createNetServer((conn) => {
      let buf = Buffer.alloc(0);
      conn.on("data", (chunk) => {
        buf = Buffer.concat([buf, chunk]);
        while (buf.length >= 5) {
          const kind = buf.readUInt8(0);
          const len = buf.readUInt32BE(1);
          if (buf.length < 5 + len) break;
          const payload = Buffer.from(buf.subarray(5, 5 + len));
          buf = buf.subarray(5 + len);
          receivedFrames.push({ kind, payload });
          if (kind === 0x01) {
            const hello = Buffer.from("s_r2", "utf8");
            const h = Buffer.alloc(5 + hello.length);
            h.writeUInt8(0x10, 0);
            h.writeUInt32BE(hello.length, 1);
            hello.copy(h, 5);
            conn.write(h);
            const rsz = Buffer.alloc(9);
            rsz.writeUInt8(0x03, 0);
            rsz.writeUInt32BE(4, 1);
            rsz.writeUInt16BE(132, 5);
            rsz.writeUInt16BE(43, 7);
            conn.write(rsz);
          }
        }
      });
    });
    await new Promise<void>((resolve) => server.listen(sockPath, resolve));
    try {
      const seenResizes: Array<{ cols: number; rows: number }> = [];
      let sawHello = false;
      const handle = await connectLocalTerminalSocket(
        "s_r2",
        {
          onHello: () => {
            sawHello = true;
          },
          onResize: (cols, rows) => {
            seenResizes.push({ cols, rows });
          },
        },
        { manifestDir: sockDir },
      );
      // Immediately queue input + resize BEFORE connect fires!
      handle.sendInput(Buffer.from("early\n", "utf8"));
      handle.sendResize(100, 30);

      await waitFor(() => sawHello && seenResizes.length === 1 && receivedFrames.length >= 3);
      expect(receivedFrames[0]?.kind).toBe(0x01); // FRAME_AUTH strictly first!
      expect(receivedFrames[0]?.payload.toString("utf8")).toBe(token);
      expect(receivedFrames[1]?.kind).toBe(0x02); // FRAME_INPUT second
      expect(receivedFrames[1]?.payload.toString("utf8")).toBe("early\n");
      expect(receivedFrames[2]?.kind).toBe(0x03); // FRAME_RESIZE third
      expect(seenResizes[0]).toEqual({ cols: 132, rows: 43 });
      handle.close();
    } finally {
      server.close();
      await rm(sockDir, { recursive: true, force: true });
    }

    // P1-5c: Revocation wins even when grantRevision < current.grantRevision, closes live
    // DeviceSessionHub connections, and higher keyEpoch NEVER resurrects a revoked deviceId.
    const box = await createNode("boxrev");
    const { publicKey } = generateKeyPairSync("ec", { namedCurve: "P-256" });
    const spkiB64 = (publicKey.export({ type: "spki", format: "der" }) as Buffer).toString("base64");
    const { spkiB64: normalizedSpki } = normalizeAndValidateDevicePublicKey("webauthn_es256", spkiB64);
    const now = Date.now();
    await box.db.execute({
      sql: `INSERT INTO owner_devices (
        device_id, label, device_kind, auth_kind, public_key_spki_b64,
        credential_id, key_epoch, grant_revision,
        status, resources_json, operate_expires_at,
        created_at, approved_at, last_seen_at, revoked_at, revoked_reason
      ) VALUES ('dev_tomb', 'Tomb Phone', 'phone', 'webauthn_es256', ?, 'cred_t', 1, 5, 'active', '{"agentIds":[],"threadIds":[],"projectIds":[]}', NULL, ?, ?, NULL, NULL, NULL)`,
      args: [normalizedSpki, now, now],
    });
    const hub = new DeviceSessionHub();
    let closedReason: string | undefined;
    hub.register("dev_tomb", (_code, reason) => {
      closedReason = reason;
    });

    // Incoming revocation with LOWER grantRevision (2 < 5) must still win unconditionally!
    const res1 = await mergeReplicatedOwnerDevices(
      box.db,
      [
        {
          deviceId: "dev_tomb",
          label: "Tomb Phone",
          deviceKind: "phone",
          authKind: "webauthn_es256",
          publicKeySpkiB64: normalizedSpki,
          credentialId: "cred_t",
          keyEpoch: 1,
          grantRevision: 2,
          status: "revoked",
          scopes: ["read"],
          resources: { agentIds: [], threadIds: [], projectIds: [] },
          operateExpiresAt: null,
          createdAt: now,
          approvedAt: now,
          lastSeenAt: null,
          revokedAt: now + 5,
          revokedReason: "stolen",
        },
      ],
      { deviceSessionHub: hub },
    );
    expect(res1.applied).toBe(1);
    expect(closedReason).toBe("stolen");
    expect((await listOwnerDevices(box.db))[0]?.status).toBe("revoked");

    // Incoming active record at HIGHER keyEpoch (99 > 1) MUST NOT resurrect revoked deviceId!
    const res2 = await mergeReplicatedOwnerDevices(box.db, [
      {
        deviceId: "dev_tomb",
        label: "Tomb Phone",
        deviceKind: "phone",
        authKind: "webauthn_es256",
        publicKeySpkiB64: normalizedSpki,
        credentialId: "cred_t",
        keyEpoch: 99,
        grantRevision: 99,
        status: "active",
        scopes: ["read"],
        resources: { agentIds: [], threadIds: [], projectIds: [] },
        operateExpiresAt: null,
        createdAt: now,
        approvedAt: now,
        lastSeenAt: null,
        revokedAt: null,
        revokedReason: null,
      },
    ]);
    expect(res2.applied).toBe(0);
    expect((await listOwnerDevices(box.db))[0]?.status).toBe("revoked");
  });

  it("rewrites proxied history and recording binding.gateway to the local gateway origin for cross-port owner links", async () => {
    const desk = await createNode("desk");
    const box = await createNode("box");

    await seedRemoteAgent(box.db, "a_box_hist", "BoxHist", "s_box_hist");

    let failWith503 = false;
    registerPeerSessionHandlers(box.manager, {
      db: () => box.db,
      apiV1: async (req) => {
        const u = new URL(req.url);
        if (failWith503) {
          return Response.json(
            { error: { code: "recording_disabled", message: "recording disabled" } },
            { status: 503 },
          );
        }
        if (u.pathname.endsWith("/history")) {
          return Response.json(
            {
              version: 1,
              binding: {
                agentId: "a_box_hist",
                sessionId: "s_box_hist",
                gateway: "http://127.0.0.1:4397",
              },
              events: [],
            },
            {
              status: 200,
              headers: {
                "x-nexus-agent-id": "a_box_hist",
                "x-nexus-session-id": "s_box_hist",
                "x-nexus-runtime-id": "s_box_hist",
              },
            },
          );
        }
        if (u.pathname.endsWith("/recording")) {
          return Response.json(
            {
              version: 1,
              binding: {
                agentId: "a_box_hist",
                sessionId: "s_box_hist",
                gateway: "http://127.0.0.1:4397",
              },
              recording: { status: "active" },
            },
            {
              status: 200,
              headers: {
                "x-nexus-agent-id": "a_box_hist",
                "x-nexus-session-id": "s_box_hist",
                "x-nexus-runtime-id": "s_box_hist",
              },
            },
          );
        }
        return Response.json({ ok: true });
      },
      prompt: async () => Response.json({ ok: true }, { status: 201 }),
      interrupt: async () => Response.json({ ok: true }, { status: 201 }),
    });

    const ownerLink = await box.manager.createInboundLink("desk", undefined, "owner");
    await desk.manager.addOutboundLink("box", box.url, ownerLink.token, "owner");
    await waitFor(async () =>
      (await desk.manager.listLinks()).some((l) => l.node === "box" && l.status === "connected"),
    );
    await waitFor(async () =>
      (await canonicalMembers(desk.db)).some((m) => m.name === "BoxHist@box" && m.presence === "online"),
    );

    const deskDispatch = asLocalOperator(
      makeDispatch({
        ...testLocalOperatorDeps,
        db: async () => desk.db,
        canonicalDb: () => desk.db,
        peerLinks: () => desk.manager,
        authMode: "local-operator",
      }),
    );

    const histRes = await deskDispatch(
      new Request(
        "http://127.0.0.1:4100/api/v1/agent-sessions/s_box_hist/history?agentId=a_box_hist&expectedSessionId=s_box_hist&direction=before&limit=50&node=box",
      ),
    );
    expect(histRes.status).toBe(200);
    expect(histRes.headers.get("x-nexus-agent-id")).toBe("a_box_hist");
    expect(histRes.headers.get("x-nexus-session-id")).toBe("s_box_hist");
    const histBody = (await histRes.json()) as {
      binding: { agentId: string; sessionId: string; gateway: string };
    };
    expect(histBody.binding).toEqual({
      agentId: "a_box_hist",
      sessionId: "s_box_hist",
      gateway: "http://127.0.0.1:4100",
    });

    const recRes = await deskDispatch(
      new Request(
        "http://127.0.0.1:4100/api/v1/agent-sessions/s_box_hist/recording?agentId=a_box_hist&expectedSessionId=s_box_hist&node=box",
      ),
    );
    expect(recRes.status).toBe(200);
    const recBody = (await recRes.json()) as {
      binding: { agentId: string; sessionId: string; gateway: string };
    };
    expect(recBody.binding).toEqual({
      agentId: "a_box_hist",
      sessionId: "s_box_hist",
      gateway: "http://127.0.0.1:4100",
    });

    // Non-200 (503 recording_disabled) passes through untouched.
    failWith503 = true;
    const errRes = await deskDispatch(
      new Request(
        "http://127.0.0.1:4100/api/v1/agent-sessions/s_box_hist/history?agentId=a_box_hist&expectedSessionId=s_box_hist&direction=before&limit=50&node=box",
      ),
    );
    expect(errRes.status).toBe(503);
    const errBody = (await errRes.json()) as { error: { code: string } };
    expect(errBody.error.code).toBe("recording_disabled");
  });
});

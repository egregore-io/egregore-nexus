import { generateKeyPairSync, sign as cryptoSign } from "node:crypto";
import { EventEmitter } from "node:events";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

import { createClient, type Client } from "@libsql/client";
import { afterEach, describe, expect, it, vi } from "vitest";
import WebSocket from "ws";

import { makeDispatch } from "../../routes/api/v1/$";
import { handleWs, attachAguiWsUpgrade } from "../agui/ws.mjs";
import { handleConversationInterruptPost } from "../httpApi/conversation.interrupt";
import { handleConversationPromptPost } from "../httpApi/conversation.prompt";
import { handleConversationSteerPost } from "../httpApi/conversation.steer";
import { observeScoped } from "../httpApi/agui.observe";
import { PeerLinkManager } from "../peer/manager";
import { loadOrCreateNodeSigningIdentity } from "../peer/nodeIdentity";
import { PEER_WS_PATH } from "../peer/protocol";
import { GatewayChangeBus } from "../store/changeBus";
import { migrateGatewayStore } from "../store/migrations";
import { canonicalDeviceAuthPayload, canonicalEnrollmentProofPayload, sha256Buffer } from "./crypto";
import { DeviceSessionHub } from "./sessionHub";
import { readRemoteAccessPolicy } from "./store";

class FakeWsSocket extends EventEmitter {
  sent: string[] = [];
  closed: { code?: number; reason?: string } | null = null;
  bufferedAmount = 0;

  send(data: string | Buffer) {
    this.sent.push(String(data));
  }

  close(code?: number, reason?: string) {
    if (this.closed) return;
    this.closed = { code, reason };
    this.emit("close");
  }
}

const tempDirs: string[] = [];
const cleanups: Array<() => Promise<void> | void> = [];

afterEach(async () => {
  while (cleanups.length > 0) {
    await Promise.resolve().then(() => cleanups.pop()!()).catch(() => undefined);
  }
  while (tempDirs.length > 0) {
    await rm(tempDirs.pop()!, { recursive: true, force: true });
  }
});

function generateEd25519Key() {
  const { publicKey, privateKey } = generateKeyPairSync("ed25519");
  const spkiB64 = (publicKey.export({ format: "der", type: "spki" }) as Buffer).toString("base64");
  const fingerprint = sha256Buffer(Buffer.from(spkiB64, "base64")).toString("hex");
  return {
    spkiB64,
    fingerprint,
    sign(payload: Buffer): string {
      return cryptoSign(null, payload, privateKey).toString("base64url");
    },
  };
}

async function seedTestAgent(db: Client) {
  await db.batch(
    [
      `INSERT INTO identities (agent_id, name, owner, role, tier, metadata_json, updated_at)
       VALUES ('a_trisha', 'trisha', 'earl', 'agent', 'agent', '{"ownerSessionId":"local-operator"}', 100)`,
      `INSERT INTO runtime_descriptors
         (runtime_id, agent_id, session_id, harness, mode, status, updated_at)
       VALUES ('r_trisha', 'a_trisha', 's_trisha', 'codex', 'headless', 'online', 100)`,
      `INSERT INTO threads (thread_id, name, created_at, updated_at)
       VALUES ('t_design', 'design', 100, 100)`,
    ],
    "write",
  );
}

async function setupNode() {
  const folder = await mkdtemp(join(tmpdir(), "nexus-t957-remote-access-"));
  tempDirs.push(folder);
  const db = createClient({ url: pathToFileURL(join(folder, "gateway.db")).href });
  cleanups.push(() => db.close());
  await migrateGatewayStore(db);
  await seedTestAgent(db);

  let clock = Date.now();
  const signing = loadOrCreateNodeSigningIdentity({
    nexusHome: folder,
    readMachineId: () => `remote-access-machine-${folder}`,
    now: () => clock,
  });
  const hub = new DeviceSessionHub();
  const submittedCommands: Array<{ kind: string; params: unknown }> = [];
  const sentMessages: Array<{ to: unknown; body: string }> = [];

  const dispatch = makeDispatch({
    db: async () => db,
    canonicalDb: () => db,
    authMode: "local-operator",
    now: () => clock,
    nodeSigningIdentity: () => signing,
    deviceSessionHub: hub,
    remoteAddress: "127.0.0.1",
    requireLocalSocket: true,
    commands: {
      submit: async <T>(kind: string, params: unknown) => {
        submittedCommands.push({ kind, params });
        return { ok: true } as T;
      },
    },
    messagePost: {
      send: async (req) => {
        sentMessages.push({ to: req.to, body: req.body });
        return { messageId: "m_dev_1", fanout: 1 };
      },
    },
  });

  const commandIngress = {
    nexusHome: folder,
    daemonBootId: async () => "boot_t957_test",
    timeoutMs: 0,
    daemonCommand: async (command: string, params: unknown) => {
      submittedCommands.push({ kind: command, params });
      return { accepted: true, delivered: true, sessionId: "s_trisha", mode: "interrupt_and_send" };
    },
    daemonEnqueue: async (command: string, params: unknown) => {
      submittedCommands.push({ kind: command, params });
      return {
        commandId: `cmd_${submittedCommands.length}`,
        status: "pending",
        createdAt: clock,
        revision: 1,
        seq: submittedCommands.length,
        sessionId: "s_trisha",
      };
    },
  };

  const pairAndVerify = async (label = "Earl Phone") => {
    const key = generateEd25519Key();
    const issueRes = await dispatch(
      new Request("http://127.0.0.1/api/v1/devices/enrollments", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({}),
      }),
    );
    const issued = (await issueRes.json()) as {
      enrollmentId: string;
      pairingCode: string;
      confirmationCode: string;
    };
    const claimRes = await dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/enroll/claim", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          pairingCode: issued.pairingCode,
          label,
          deviceKind: "phone",
          authKind: "ed25519",
          publicKeySpkiB64: key.spkiB64,
          proofSignatureB64: key.sign(
            canonicalEnrollmentProofPayload({
              nodeId: signing.nodeId,
              enrollmentCode: issued.pairingCode,
              publicKeyFingerprint: key.fingerprint,
            }),
          ),
        }),
      }),
    );
    expect(claimRes.status).toBe(202);
    const approveRes = await dispatch(
      new Request(`http://127.0.0.1/api/v1/devices/enrollments/${issued.enrollmentId}/approve`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ confirmationCode: issued.confirmationCode }),
      }),
    );
    const { device } = (await approveRes.json()) as { device: { deviceId: string } };
    const chRes = await dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/challenge", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ deviceId: device.deviceId }),
      }),
    );
    const ch = (await chRes.json()) as {
      challengeId: string;
      challengeB64: string;
      nodeId: string;
      keyEpoch: number;
    };
    const verifyRes = await dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/verify", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          deviceId: device.deviceId,
          challengeId: ch.challengeId,
          keyEpoch: ch.keyEpoch,
          signatureB64: key.sign(
            canonicalDeviceAuthPayload({
              nodeId: ch.nodeId,
              deviceId: device.deviceId,
              keyEpoch: ch.keyEpoch,
              challengeB64: ch.challengeB64,
            }),
          ),
        }),
      }),
    );
    const { token } = (await verifyRes.json()) as { token: string };
    return { deviceId: device.deviceId, token, key };
  };

  return {
    folder,
    db,
    signing,
    hub,
    dispatch,
    commandIngress,
    submittedCommands,
    sentMessages,
    pairAndVerify,
  };
}

describe("T-957 remote_access default-off toggle and device capability/stream enforcement", () => {
  it("defaults remote_access to OFF and rejects all device auth/claim/requests with 403 remote_access_disabled", async () => {
    const env = await setupNode();
    const policy = await readRemoteAccessPolicy(env.db);
    expect(policy.enabled).toBe(false);

    const getSettings = await env.dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access"),
    );
    expect(getSettings.status).toBe(200);
    expect(await getSettings.json()).toMatchObject({
      enabled: false,
      carrierMode: "none",
      nodeId: env.signing.nodeId,
    });

    for (const req of [
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/enroll/claim", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ pairingCode: "x", label: "x", deviceKind: "phone", authKind: "ed25519", publicKeySpkiB64: "x" }),
      }),
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/challenge", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ deviceId: "dev_1" }),
      }),
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/verify", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ deviceId: "dev_1", challengeId: "c_1", keyEpoch: 1 }),
      }),
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/logout", {
        method: "POST",
        headers: { authorization: "Bearer nx_dev_fake_token_123456" },
      }),
      new Request("https://node.remote.egregorelabs.io/api/v1/members", {
        headers: { authorization: "Bearer nx_dev_fake_token_123456" },
      }),
      new Request("https://node.remote.egregorelabs.io/api/v1/members", {
        headers: { cookie: "nexus_device_session=nx_dev_fake_token_123456" },
      }),
    ]) {
      const res = await env.dispatch(req);
      expect(res.status).toBe(403);
      expect(await res.json()).toMatchObject({
        error: { code: "remote_access_disabled" },
      });
    }
  });

  it("enforces read -> message -> operate scopes across HTTP, conversation, observe, and WS, while keeping acp-requests/respond disabled (403)", async () => {
    const env = await setupNode();
    await env.dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ enabled: true, carrierMode: "direct" }),
      }),
    );

    const { deviceId, token } = await env.pairAndVerify();

    // 1. Default scope is ["read"] ONLY.
    const whoamiRes = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/whoami", {
        headers: { authorization: `Bearer ${token}` },
      }),
    );
    expect(whoamiRes.status).toBe(200);
    expect(await whoamiRes.json()).toMatchObject({
      devicePrincipal: { deviceId, scopes: ["read"] },
    });

    const membersRes = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/members", {
        headers: { authorization: `Bearer ${token}` },
      }),
    );
    expect(membersRes.status).toBe(200);

    const runtimesRes = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/runtimes", {
        headers: { authorization: `Bearer ${token}` },
      }),
    );
    expect(runtimesRes.status).toBe(200);

    // Read-only device CANNOT send DMs, prompt, interrupt, steer, or respond to permission requests.
    const dmDenied = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/messages", {
        method: "POST",
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
        body: JSON.stringify({ to: { verb: "dm", name: "trisha" }, body: "hi" }),
      }),
    );
    expect(dmDenied.status).toBe(403);

    const promptDenied = await handleConversationPromptPost(
      new Request("https://node.remote.egregorelabs.io/api/conversation/prompt", {
        method: "POST",
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
        body: JSON.stringify({ name: "trisha", agentId: "a_trisha", expectedSessionId: "s_trisha", text: "hi" }),
      }),
      { getWriteDb: async () => env.db, canonicalDb: () => env.db, commandIngress: env.commandIngress },
    );
    expect(promptDenied.status).toBe(403);

    const interruptDenied = await handleConversationInterruptPost(
      new Request("https://node.remote.egregorelabs.io/api/conversation/interrupt", {
        method: "POST",
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
        body: JSON.stringify({ name: "trisha", agentId: "a_trisha", expectedSessionId: "s_trisha", clientMessageId: "stop_1" }),
      }),
      { getWriteDb: async () => env.db, canonicalDb: () => env.db, commandIngress: env.commandIngress },
    );
    expect(interruptDenied.status).toBe(403);

    const steerDenied = await handleConversationSteerPost(
      new Request("https://node.remote.egregorelabs.io/api/conversation/steer", {
        method: "POST",
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
        body: JSON.stringify({ name: "trisha", agentId: "a_trisha", expectedSessionId: "s_trisha", text: "steer" }),
      }),
      { getWriteDb: async () => env.db, canonicalDb: () => env.db, commandIngress: env.commandIngress },
    );
    expect(steerDenied.status).toBe(403);

    const acpRespondDenied = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/sessions/s_trisha/acp-requests/req_1/respond", {
        method: "POST",
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
        body: JSON.stringify({
          runtimeId: "r_trisha",
          method: "session/request_permission",
          outcome: { outcome: "selected", optionId: "allow" },
        }),
      }),
    );
    expect(acpRespondDenied.status).toBe(403);
    expect(await acpRespondDenied.json()).toMatchObject({
      error: { code: "remote_permission_approval_disabled" },
    });

    // WS with ["read"] allows ping & subscribe, rejects input & interrupt.
    const readSocket = new FakeWsSocket();
    const readWsHandle = handleWs(
      readSocket as never,
      new Request("https://node.remote.egregorelabs.io/api/agui/ws", {
        headers: { authorization: `Bearer ${token}` },
      }),
      {
        deviceDb: () => env.db,
        deviceSessionHub: env.hub,
        developerEvents: {
          subscribe: () => ({ ready: Promise.resolve(), close: vi.fn() }),
        },
        busInput: vi.fn(),
        interruptInput: vi.fn(),
      },
    );
    readSocket.emit("message", JSON.stringify({ t: "ping" }));
    await vi.waitFor(() => expect(readSocket.sent.length).toBeGreaterThanOrEqual(1));
    expect(JSON.parse(readSocket.sent[0]!)).toEqual({ t: "pong" });

    readSocket.emit(
      "message",
      JSON.stringify({ t: "input", mode: "bus", target: { verb: "dm", name: "trisha" }, text: "nope", clientMessageId: "c1" }),
    );
    await vi.waitFor(() => expect(readSocket.sent.length).toBeGreaterThanOrEqual(2));
    expect(JSON.parse(readSocket.sent[1]!)).toMatchObject({ t: "input.err", status: 403 });

    readSocket.emit("message", JSON.stringify({ t: "interrupt", clientMessageId: "stop_ws" }));
    await vi.waitFor(() => expect(readSocket.sent.length).toBeGreaterThanOrEqual(3));
    expect(JSON.parse(readSocket.sent[2]!)).toMatchObject({ t: "interrupt.err", status: 403 });
    readWsHandle.close(1000, "done");

    // 2. Grant ["read", "message"]: enables DM & prompt, still refuses interrupt/steer & acp-requests/respond.
    await env.dispatch(
      new Request(`http://127.0.0.1/api/v1/devices/${deviceId}/grants`, {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ scopes: ["read", "message"] }),
      }),
    );

    const dmAllowed = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/messages", {
        method: "POST",
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
        body: JSON.stringify({ to: { verb: "dm", name: "trisha" }, body: "hello trisha" }),
      }),
    );
    expect(dmAllowed.status).toBe(201);
    expect(env.sentMessages).toHaveLength(1);

    const promptAllowed = await handleConversationPromptPost(
      new Request("https://node.remote.egregorelabs.io/api/conversation/prompt", {
        method: "POST",
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
        body: JSON.stringify({ name: "trisha", agentId: "a_trisha", expectedSessionId: "s_trisha", text: "hi" }),
      }),
      { getWriteDb: async () => env.db, canonicalDb: () => env.db, commandIngress: env.commandIngress },
    );
    expect(promptAllowed.status).toBe(201);

    const interruptStillDenied = await handleConversationInterruptPost(
      new Request("https://node.remote.egregorelabs.io/api/conversation/interrupt", {
        method: "POST",
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
        body: JSON.stringify({ name: "trisha", agentId: "a_trisha", expectedSessionId: "s_trisha", clientMessageId: "stop_2" }),
      }),
      { getWriteDb: async () => env.db, canonicalDb: () => env.db, commandIngress: env.commandIngress },
    );
    expect(interruptStillDenied.status).toBe(403);

    // 3. Grant ["read", "message", "operate"]: enables interrupt & steer, STILL refuses acp-requests/respond (f8bf4ab2).
    await env.dispatch(
      new Request(`http://127.0.0.1/api/v1/devices/${deviceId}/grants`, {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ scopes: ["read", "message", "operate"] }),
      }),
    );

    const interruptAllowed = await handleConversationInterruptPost(
      new Request("https://node.remote.egregorelabs.io/api/conversation/interrupt", {
        method: "POST",
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
        body: JSON.stringify({ name: "trisha", agentId: "a_trisha", expectedSessionId: "s_trisha", clientMessageId: "stop_3" }),
      }),
      { getWriteDb: async () => env.db, canonicalDb: () => env.db, commandIngress: env.commandIngress },
    );
    expect(interruptAllowed.status).toBe(201);

    const steerAllowed = await handleConversationSteerPost(
      new Request("https://node.remote.egregorelabs.io/api/conversation/steer", {
        method: "POST",
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
        body: JSON.stringify({ name: "trisha", agentId: "a_trisha", expectedSessionId: "s_trisha", text: "steer now" }),
      }),
      { getWriteDb: async () => env.db, canonicalDb: () => env.db, commandIngress: env.commandIngress },
    );
    expect(steerAllowed.status).toBe(201);

    const acpStillDisabled = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/sessions/s_trisha/acp-requests/req_1/respond", {
        method: "POST",
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
        body: JSON.stringify({
          runtimeId: "r_trisha",
          method: "session/request_permission",
          outcome: { outcome: "selected", optionId: "allow" },
        }),
      }),
    );
    expect(acpStillDisabled.status).toBe(403);
    expect(await acpStillDisabled.json()).toMatchObject({
      error: { code: "remote_permission_approval_disabled" },
    });

    // Observe raw lane is also forbidden for remote devices; agui observe is allowed.
    const rawObserveDenied = await observeScoped(
      new Request("https://node.remote.egregorelabs.io/api/agui/observe?session=trisha&lane=raw", {
        headers: { authorization: `Bearer ${token}` },
      }),
      { canonicalDb: () => env.db, getWriteDb: async () => env.db, deviceSessionHub: env.hub },
    );
    expect(rawObserveDenied.status).toBe(403);

    // Logout revokes session immediately.
    const logoutRes = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/logout", {
        method: "POST",
        headers: { authorization: `Bearer ${token}` },
      }),
    );
    expect(logoutRes.status).toBe(200);
    const afterLogout = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/whoami", {
        headers: { authorization: `Bearer ${token}` },
      }),
    );
    expect(afterLogout.status).toBe(401);
  });

  it("closes active remote-device WS/SSE on revoke or remote_access OFF while keeping local WS and PeerLinkManager peer links 100% open", async () => {
    const env = await setupNode();

    // Start a real second node and establish an active PeerLinkManager peer link while remote_access is OFF!
    const peerFolder = await mkdtemp(join(tmpdir(), "nexus-t957-peer-node-"));
    tempDirs.push(peerFolder);
    const peerDb = createClient({ url: pathToFileURL(join(peerFolder, "peer.db")).href });
    cleanups.push(() => peerDb.close());
    await migrateGatewayStore(peerDb);

    const deskManager = new PeerLinkManager({
      db: () => env.db,
      localNodeName: "desk",
      nexusHome: env.folder,
      machineIdReader: () => `desk-${env.folder}`,
      changeBus: new GatewayChangeBus(),
      reconnectInitialMs: 50,
      reconnectMaxMs: 120,
      pingIntervalMs: 5_000,
    });
    const peerManager = new PeerLinkManager({
      db: () => peerDb,
      localNodeName: "box2",
      nexusHome: peerFolder,
      machineIdReader: () => `box2-${peerFolder}`,
      changeBus: new GatewayChangeBus(),
      reconnectInitialMs: 50,
      reconnectMaxMs: 120,
      pingIntervalMs: 5_000,
    });
    await deskManager.start();
    await peerManager.start();

    const deskServer = createServer((_req, res) => {
      res.statusCode = 404;
      res.end();
    });
    const peerServer = createServer((_req, res) => {
      res.statusCode = 404;
      res.end();
    });

    const wss = await attachAguiWsUpgrade(deskServer, {
      fetchHandler: env.dispatch,
      peerLinkManager: deskManager,
      deviceDb: () => env.db,
      deviceSessionHub: env.hub,
    });

    peerServer.on("upgrade", (req, socket, head) => {
      const pathname = new URL(req.url ?? "/", "http://127.0.0.1").pathname;
      if (pathname === PEER_WS_PATH) {
        void peerManager.handleUpgrade(req, socket, head);
        return;
      }
      socket.destroy();
    });
    await new Promise<void>((resolve) => deskServer.listen(0, "127.0.0.1", resolve));
    await new Promise<void>((resolve) => peerServer.listen(0, "127.0.0.1", resolve));
    // Push LIFO so managers and wss stop BEFORE http servers close, matching peerLink.test.ts.
    cleanups.push(() => {
      peerServer.closeAllConnections?.();
      return new Promise<void>((resolve) => peerServer.close(() => resolve()));
    });
    cleanups.push(() => {
      deskServer.closeAllConnections?.();
      return new Promise<void>((resolve) => deskServer.close(() => resolve()));
    });
    cleanups.push(() => peerManager.stop());
    cleanups.push(() => deskManager.stop());
    cleanups.push(() => wss.shutdown());

    const deskPort = (deskServer.address() as AddressInfo).port;
    const peerPort = (peerServer.address() as AddressInfo).port;

    // Pair peer link between desk and box2 while remote_access is OFF!
    const invite = await peerManager.createInvite({
      node: "desk",
      mode: "owner",
      publicUrl: `http://127.0.0.1:${peerPort}`,
    });
    await deskManager.acceptInvite({
      inviteCode: invite.inviteCode!,
    });
    await vi.waitFor(async () => {
      const link = await deskManager.listLinks();
      expect(link[0]?.status).toBe("connected");
    });

    // Open a local Lens WS connection on deskServer (no device token).
    const localWs = new WebSocket(`ws://127.0.0.1:${deskPort}/api/agui/ws`);
    await new Promise<void>((resolve, reject) => {
      localWs.once("open", () => resolve());
      localWs.once("error", reject);
    });
    cleanups.push(() => {
      if (localWs.readyState === WebSocket.OPEN) localWs.close();
    });

    // Enable remote_access and pair two remote devices (D1 and D2).
    await env.dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ enabled: true, carrierMode: "direct" }),
      }),
    );
    const dev1 = await env.pairAndVerify("Device 1");
    const dev2 = await env.pairAndVerify("Device 2");

    // Open live remote-device WS for D1 and D2, plus a live SSE stream for D1.
    const ws1 = new WebSocket(`ws://127.0.0.1:${deskPort}/api/agui/ws`, {
      headers: { authorization: `Bearer ${dev1.token}` },
    });
    const ws2 = new WebSocket(`ws://127.0.0.1:${deskPort}/api/agui/ws`, {
      headers: { authorization: `Bearer ${dev2.token}` },
    });
    const ws1Closed = new Promise<{ code: number; reason: string }>((resolve) => {
      ws1.once("close", (code, reason) => resolve({ code, reason: reason.toString() }));
    });
    const ws2Closed = new Promise<{ code: number; reason: string }>((resolve) => {
      ws2.once("close", (code, reason) => resolve({ code, reason: reason.toString() }));
    });
    await Promise.all([
      new Promise<void>((resolve, reject) => {
        ws1.once("open", () => resolve());
        ws1.once("error", reject);
      }),
      new Promise<void>((resolve, reject) => {
        ws2.once("open", () => resolve());
        ws2.once("error", reject);
      }),
    ]);

    const sseRes = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/members/events", {
        headers: { authorization: `Bearer ${dev1.token}` },
      }),
    );
    expect(sseRes.status).toBe(200);
    const sseReader = sseRes.body!.getReader();
    cleanups.push(() => sseReader.cancel());
    // Drain the initial roster.ready frame before revoking so the next read observes teardown.
    const sseReady = await sseReader.read();
    expect(sseReady.done).toBe(false);
    cleanups.push(() => {
      ws1.terminate();
      ws2.terminate();
    });

    await vi.waitFor(() => {
      expect(env.hub.activeCount(dev1.deviceId)).toBe(2); // 1 WS + 1 SSE
      expect(env.hub.activeCount(dev2.deviceId)).toBe(1); // 1 WS
    });

    // 1. Revoking Device 1 immediately closes D1's WS (4403) and aborts D1's SSE, while D2, localWs, and PeerLink stay open!
    const revoke1 = await env.dispatch(
      new Request(`http://127.0.0.1/api/v1/devices/${dev1.deviceId}/revoke`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ reason: "midstream_revoke" }),
      }),
    );
    expect(revoke1.status).toBe(200);
    expect(await ws1Closed).toEqual({ code: 4403, reason: "device_revoked" });
    const sseNext = await sseReader.read();
    expect(sseNext.done).toBe(true);
    expect(ws2.readyState).toBe(WebSocket.OPEN);
    expect(localWs.readyState).toBe(WebSocket.OPEN);

    // 2. Toggling remote_access OFF immediately closes remaining remote-device WS (D2) with 4403,
    //    AND leaves localWs AND PeerLinkManager peer link 100% open and functional!
    const offRes = await env.dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ enabled: false }),
      }),
    );
    expect(offRes.status).toBe(200);
    expect(await ws2Closed).toEqual({ code: 4403, reason: "remote_access_disabled" });

    // Local Lens WS still works!
    expect(localWs.readyState).toBe(WebSocket.OPEN);
    const localPong = new Promise<string>((resolve) => {
      localWs.once("message", (msg) => resolve(String(msg)));
    });
    localWs.send(JSON.stringify({ t: "ping" }));
    expect(JSON.parse(await localPong)).toEqual({ t: "pong" });

    // PeerLinkManager node-to-node peer link is STILL connected and operational!
    const linksAfterOff = await deskManager.listLinks();
    expect(linksAfterOff[0]?.status).toBe("connected");
    const peerLinksAfterOff = await peerManager.listLinks();
    expect(peerLinksAfterOff[0]?.status).toBe("connected");
  });
});

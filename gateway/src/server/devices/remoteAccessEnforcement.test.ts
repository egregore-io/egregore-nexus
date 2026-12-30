// @vitest-environment node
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

import { CommandQueueState, SteerCapability } from "@shared/types";
import { makeDispatch } from "../../routes/api/v1/$";
import { CommandQueueHub, handleWs, attachAguiWsUpgrade } from "../agui/ws.mjs";
import type { DaemonIpcCaller } from "../daemon/ipc";
import { handleConversationQueueGet, handleConversationQueuePost } from "../command/sessionQueue";
import { handleConversationInterruptPost } from "../httpApi/conversation.interrupt";
import { handleConversationPromptPost } from "../httpApi/conversation.prompt";
import { handleConversationSteerPost } from "../httpApi/conversation.steer";
import { observeScoped } from "../httpApi/agui.observe";
import { PeerLinkManager } from "../peer/manager";
import { loadOrCreateNodeSigningIdentity } from "../peer/nodeIdentity";
import { PEER_WS_PATH } from "../peer/protocol";
import { GatewayChangeBus } from "../store/changeBus";
import { migrateGatewayStore } from "../store/migrations";
import { applyGatewayDurableTestSchema } from "../../test/domain2DurableTestDb";
import { seedTestIdentity, seedTestRuntime } from "../store/tests/durableTestSchema";
import { seedSignedUpOwner } from "../../test/ownerFixture";
import { QUEUE_MODEL_SWITCH } from "../acp/session";
import type { DeviceAuthoritySync } from "./coreSync";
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
  await seedTestIdentity(db, { agentId: "a_triage", name: "triage", tier: "agent", metadataJson: '{"ownerSessionId":"local-operator"}', updatedAt: 100 });
  await seedTestIdentity(db, { agentId: "a_other", name: "other", tier: "agent", metadataJson: '{"ownerSessionId":"local-operator"}', updatedAt: 100 });
  await seedTestRuntime(db, { runtimeId: "r_triage", agentId: "a_triage", sessionId: "s_triage", harness: "codex", mode: "headless", status: "online", updatedAt: 100 });
  await seedTestRuntime(db, { runtimeId: "r_other", agentId: "a_other", sessionId: "s_other", harness: "codex", mode: "headless", status: "online", updatedAt: 100 });
  await db.batch(
    [
      `INSERT INTO core_shared_threads_v1 (thread_id, name, project, created_at, updated_at)
       VALUES ('t_design', 'design', 'default', 100, 100)`,
      `INSERT INTO core_shared_threads_v1 (thread_id, name, project, created_at, updated_at)
       VALUES ('t_private', 'private-sec', 'default', 100, 100)`,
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
  await applyGatewayDurableTestSchema(db);
  await seedSignedUpOwner(db);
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
  const sentCallers: unknown[] = [];

  const rawDispatch = makeDispatch({
    db: async () => db,
    canonicalDb: () => db,
    authMode: "local-operator",
    now: () => clock,
    nodeSigningIdentity: () => signing,
    deviceSessionHub: hub,
    remoteAddress: "127.0.0.1",
    requireLocalSocket: true,
    verifyLocalOperatorToken: async (tok) => tok === "nx_op_ra_enforcement",
    commands: {
      submit: async <T>(kind: string, params: unknown, caller?: unknown) => {
        submittedCommands.push({ kind, params });
        sentCallers.push(caller);
        return { ok: true } as T;
      },
    },
    messagePost: {
      send: async (req, caller) => {
        sentMessages.push({ to: req.to, body: req.body });
        sentCallers.push(caller);
        return { messageId: "m_dev_1", fanout: 1 };
      },
    },
  });
  const dispatch = (req: Request) => {
    const url = new URL(req.url);
    const isAdminPath =
      url.pathname.startsWith("/api/v1/devices") ||
      url.pathname === "/api/v1/admin/settings/remote-access";
    if (
      url.hostname === "127.0.0.1" &&
      isAdminPath &&
      !req.headers.has("authorization") &&
      !req.headers.has("cookie") &&
      !req.headers.has("x-forwarded-for") &&
      !req.headers.has("x-forwarded-proto") &&
      !req.headers.has("forwarded")
    ) {
      const headers = new Headers(req.headers);
      headers.set("x-nexus-operator-token", "nx_op_ra_enforcement");
      return rawDispatch(new Request(req, { headers }));
    }
    return rawDispatch(req);
  };

  const commandIngress = {
    nexusHome: folder,
    daemonBootId: async () => "boot_t957_test",
    timeoutMs: 0,
    daemonCommand: async (command: string, params: unknown, caller: DaemonIpcCaller) => {
      submittedCommands.push({ kind: command, params });
      sentCallers.push(caller);
      return { accepted: true, delivered: true, sessionId: "s_triage", mode: "interrupt_and_send" };
    },
    daemonEnqueue: async (command: string, params: unknown, caller: DaemonIpcCaller) => {
      submittedCommands.push({ kind: command, params });
      sentCallers.push(caller);
      return {
        commandId: `cmd_${submittedCommands.length}`,
        status: "pending",
        createdAt: clock,
        revision: 1,
        seq: submittedCommands.length,
        sessionId: "s_triage",
      };
    },
  };

  const pairAndVerify = async (
    label = "Owner Desktop",
    approveRights?: Record<string, unknown>,
  ) => {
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
          deviceKind: "desktop",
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
        body: JSON.stringify({
          confirmationCode: issued.confirmationCode,
          ...(approveRights ?? {}),
        }),
      }),
    );
    expect(approveRes.status).toBe(200);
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
    const verified = (await verifyRes.json()) as { token: string; sessionId: string };
    return { deviceId: device.deviceId, sessionId: verified.sessionId, token: verified.token, key };
  };

  return {
    folder,
    db,
    signing,
    hub,
    getClock: () => clock,
    setClock: (t: number) => {
      clock = t;
    },
    dispatch,
    commandIngress,
    submittedCommands,
    sentMessages,
    sentCallers,
    pairAndVerify,
  };
}

describe("remote_access default-off toggle and device capability/stream enforcement", () => {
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
      carrierMode: "relay",
      chosenAt: null,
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

  it("enforces read -> message -> operate scopes across HTTP, conversation, observe, and WS, and enforces operate scope on acp-requests/respond", async () => {
    const env = await setupNode();
    await env.dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ enabled: true, carrierMode: "direct" }),
      }),
    );

    const { deviceId, sessionId, token } = await env.pairAndVerify();

    // 1. Without explicit rights on approval, default set is the smallest set ([] + empty resources),
    //    so zero read/message/operate requests pass before rights are granted.
    for (const deniedReq of [
      new Request("https://node.remote.egregorelabs.io/api/v1/whoami", {
        headers: { authorization: `Bearer ${token}` },
      }),
      new Request("https://node.remote.egregorelabs.io/api/v1/members", {
        headers: { authorization: `Bearer ${token}` },
      }),
      new Request("https://node.remote.egregorelabs.io/api/v1/agents/a_triage", {
        headers: { authorization: `Bearer ${token}` },
      }),
      new Request("https://node.remote.egregorelabs.io/api/v1/messages", {
        method: "POST",
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
        body: JSON.stringify({ to: { verb: "dm", name: "triage" }, body: "denied before grants" }),
      }),
      new Request("https://node.remote.egregorelabs.io/api/v1/lens/store/read", {
        method: "POST",
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
        body: JSON.stringify({ table: "threads" }),
      }),
    ]) {
      const deniedRes = await env.dispatch(deniedReq);
      expect(deniedRes.status).toBe(403);
    }

    // Grant read with empty resources (deny-by-default).
    await env.dispatch(
      new Request(`http://127.0.0.1/api/v1/devices/${deviceId}/grants`, {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ scopes: ["read"] }),
      }),
    );

    const whoamiRes = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/whoami", {
        headers: { authorization: `Bearer ${token}` },
      }),
    );
    expect(whoamiRes.status).toBe(200);
    expect(await whoamiRes.json()).toMatchObject({
      devicePrincipal: {
        deviceId,
        sessionId,
        grantRevision: 2,
        scopes: ["read"],
        resources: {
          agentIds: [],
          threadIds: [],
          projectIds: [],
          operateActions: [],
          denyAgentIds: [],
          denyThreadIds: [],
        },
        operateExpiresAt: null,
      },
    });

    const membersEmptyRes = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/members", {
        headers: { authorization: `Bearer ${token}` },
      }),
    );
    expect(membersEmptyRes.status).toBe(200);
    expect(await membersEmptyRes.json()).toEqual([]);

    const ungrantedAgentRes = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/agents/a_triage", {
        headers: { authorization: `Bearer ${token}` },
      }),
    );
    expect(ungrantedAgentRes.status).toBe(403);
    expect(await ungrantedAgentRes.json()).toMatchObject({ error: { code: "resource_not_granted" } });

    // Grant read with resource selection for a_triage and t_design.
    await env.dispatch(
      new Request(`http://127.0.0.1/api/v1/devices/${deviceId}/grants`, {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          scopes: ["read"],
          resources: {
            agentIds: ["a_triage"],
            threadIds: ["t_design"],
          },
        }),
      }),
    );

    const membersRes = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/members", {
        headers: { authorization: `Bearer ${token}` },
      }),
    );
    expect(membersRes.status).toBe(200);
    const visibleMembers = (await membersRes.json()) as Array<{ agentId: string }>;
    expect(visibleMembers.map((m) => m.agentId)).toEqual(["a_triage"]);

    const runtimesRes = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/runtimes", {
        headers: { authorization: `Bearer ${token}` },
      }),
    );
    expect(runtimesRes.status).toBe(200);
    const visibleRuntimes = (await runtimesRes.json()) as { runtimes: Array<{ agentId: string }> };
    expect(visibleRuntimes.runtimes.map((r) => r.agentId)).toEqual(["a_triage"]);

    // R4: Forbidden under default Read (/history, /search, /recording, /agent-sessions/:id/history, raw acp-requests).
    for (const forbiddenReadPath of [
      "/api/v1/history",
      "/api/v1/search?q=secret",
      "/api/v1/sessions/s_triage/acp-requests",
      "/api/v1/agent-sessions/s_triage/history?agentId=a_triage&expectedSessionId=s_triage",
      "/api/v1/agent-sessions/s_triage/recording?agentId=a_triage&expectedSessionId=s_triage",
    ]) {
      const r = await env.dispatch(
        new Request(`https://node.remote.egregorelabs.io${forbiddenReadPath}`, {
          headers: { authorization: `Bearer ${token}` },
        }),
      );
      expect(r.status).toBe(403);
      expect(await r.json()).toMatchObject({ error: { code: "forbidden_for_device_read" } });
    }

    // Read-only device CANNOT send DMs, prompt, interrupt, steer, or respond to permission requests.
    const dmDenied = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/messages", {
        method: "POST",
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
        body: JSON.stringify({ to: { verb: "dm", name: "triage" }, body: "hi" }),
      }),
    );
    expect(dmDenied.status).toBe(403);

    const promptDenied = await handleConversationPromptPost(
      new Request("https://node.remote.egregorelabs.io/api/conversation/prompt", {
        method: "POST",
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
        body: JSON.stringify({ name: "triage", agentId: "a_triage", expectedSessionId: "s_triage", text: "hi" }),
      }),
      { getWriteDb: async () => env.db, canonicalDb: () => env.db, commandIngress: env.commandIngress },
    );
    expect(promptDenied.status).toBe(403);

    const interruptDenied = await handleConversationInterruptPost(
      new Request("https://node.remote.egregorelabs.io/api/conversation/interrupt", {
        method: "POST",
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
        body: JSON.stringify({ name: "triage", agentId: "a_triage", expectedSessionId: "s_triage", clientMessageId: "stop_1" }),
      }),
      { getWriteDb: async () => env.db, canonicalDb: () => env.db, commandIngress: env.commandIngress },
    );
    expect(interruptDenied.status).toBe(403);

    const steerDenied = await handleConversationSteerPost(
      new Request("https://node.remote.egregorelabs.io/api/conversation/steer", {
        method: "POST",
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
        body: JSON.stringify({ name: "triage", agentId: "a_triage", expectedSessionId: "s_triage", text: "steer" }),
      }),
      { getWriteDb: async () => env.db, canonicalDb: () => env.db, commandIngress: env.commandIngress },
    );
    expect(steerDenied.status).toBe(403);

    const acpRespondDenied = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/sessions/s_triage/acp-requests/req_1/respond", {
        method: "POST",
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
        body: JSON.stringify({
          runtimeId: "r_triage",
          method: "session/request_permission",
          outcome: { outcome: "selected", optionId: "allow" },
        }),
      }),
    );
    expect(acpRespondDenied.status).toBe(403);
    expect(await acpRespondDenied.json()).toMatchObject({
      error: { code: "scope_not_granted" },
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
      JSON.stringify({ t: "input", mode: "bus", target: { verb: "dm", name: "triage" }, text: "nope", clientMessageId: "c1" }),
    );
    await vi.waitFor(() => expect(readSocket.sent.length).toBeGreaterThanOrEqual(2));
    expect(JSON.parse(readSocket.sent[1]!)).toMatchObject({ t: "input.err", status: 403 });

    readSocket.emit("message", JSON.stringify({ t: "interrupt", clientMessageId: "stop_ws" }));
    await vi.waitFor(() => expect(readSocket.sent.length).toBeGreaterThanOrEqual(3));
    expect(JSON.parse(readSocket.sent[2]!)).toMatchObject({ t: "interrupt.err", status: 403 });
    readWsHandle.close(1000, "done");

    // 2. Grant ["read", "message"] scoped to a_triage + t_design:
    //    enables DM to triage & post to design, blocks ungranted a_other / t_private,
    //    and ALWAYS rejects direct harness prompt/steer (403 direct_harness_input_forbidden)!
    await env.dispatch(
      new Request(`http://127.0.0.1/api/v1/devices/${deviceId}/grants`, {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          scopes: ["read", "message"],
          resources: {
            agentIds: ["a_triage"],
            threadIds: ["t_design"],
          },
        }),
      }),
    );

    const dmAllowed = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/messages", {
        method: "POST",
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
        body: JSON.stringify({ to: { verb: "dm", name: "triage" }, body: "hello triage" }),
      }),
    );
    expect(dmAllowed.status).toBe(201);
    expect(env.sentMessages).toHaveLength(1);

    const dmUngranted = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/messages", {
        method: "POST",
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
        body: JSON.stringify({ to: { verb: "dm", name: "other" }, body: "nope" }),
      }),
    );
    expect(dmUngranted.status).toBe(403);
    expect(await dmUngranted.json()).toMatchObject({ error: { code: "resource_not_granted" } });

    const promptForbidden = await handleConversationPromptPost(
      new Request("https://node.remote.egregorelabs.io/api/conversation/prompt", {
        method: "POST",
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
        body: JSON.stringify({ name: "triage", agentId: "a_triage", expectedSessionId: "s_triage", text: "hi" }),
      }),
      { getWriteDb: async () => env.db, canonicalDb: () => env.db, commandIngress: env.commandIngress },
    );
    expect(promptForbidden.status).toBe(403);
    expect(await promptForbidden.json()).toMatchObject({ error: { code: "direct_harness_input_forbidden" } });

    const interruptStillDenied = await handleConversationInterruptPost(
      new Request("https://node.remote.egregorelabs.io/api/conversation/interrupt", {
        method: "POST",
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
        body: JSON.stringify({ name: "triage", agentId: "a_triage", expectedSessionId: "s_triage", clientMessageId: "stop_2" }),
      }),
      { getWriteDb: async () => env.db, canonicalDb: () => env.db, commandIngress: env.commandIngress },
    );
    expect(interruptStillDenied.status).toBe(403);

    // 3. Grant ["read", "message", "operate"] with operateActions: ["stop"]:
    //    enables interrupt for a_triage, STILL blocks steer/prompt (403 direct_harness_input_forbidden),
    //    and permits acp-requests/respond past the device-scope gate (reaching the broker/daemon layer).
    await env.dispatch(
      new Request(`http://127.0.0.1/api/v1/devices/${deviceId}/grants`, {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          scopes: ["read", "message", "operate"],
          resources: {
            agentIds: ["a_triage"],
            threadIds: ["t_design"],
            operateActions: ["stop"],
          },
          operateTtlMs: 60_000,
        }),
      }),
    );

    const interruptAllowed = await handleConversationInterruptPost(
      new Request("https://node.remote.egregorelabs.io/api/conversation/interrupt", {
        method: "POST",
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
        body: JSON.stringify({ name: "triage", agentId: "a_triage", expectedSessionId: "s_triage", clientMessageId: "stop_3" }),
      }),
      { getWriteDb: async () => env.db, canonicalDb: () => env.db, commandIngress: env.commandIngress },
    );
    expect(interruptAllowed.status).toBe(201);

    const steerForbidden = await handleConversationSteerPost(
      new Request("https://node.remote.egregorelabs.io/api/conversation/steer", {
        method: "POST",
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
        body: JSON.stringify({ name: "triage", agentId: "a_triage", expectedSessionId: "s_triage", text: "steer now" }),
      }),
      { getWriteDb: async () => env.db, canonicalDb: () => env.db, commandIngress: env.commandIngress },
    );
    expect(steerForbidden.status).toBe(403);
    expect(await steerForbidden.json()).toMatchObject({ error: { code: "direct_harness_input_forbidden" } });

    const acpWithOperate = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/sessions/s_triage/acp-requests/req_1/respond", {
        method: "POST",
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
        body: JSON.stringify({
          runtimeId: "r_triage",
          method: "session/request_permission",
          outcome: { outcome: "selected", optionId: "allow" },
        }),
      }),
    );
    expect(acpWithOperate.status).not.toBe(403);

    // Observe raw lane is also forbidden for remote devices; agui observe is allowed.
    const rawObserveDenied = await observeScoped(
      new Request("https://node.remote.egregorelabs.io/api/agui/observe?session=triage&lane=raw", {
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
    await applyGatewayDurableTestSchema(peerDb);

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
    const firstDevice = await env.pairAndVerify("Device 1", { scopes: ["read"] });
    const secondDevice = await env.pairAndVerify("Device 2", { scopes: ["read"] });

    // Open live remote-device WS for D1 and D2, plus a live SSE stream for D1.
    const ws1 = new WebSocket(`ws://127.0.0.1:${deskPort}/api/agui/ws`, {
      headers: { authorization: `Bearer ${firstDevice.token}` },
    });
    const ws2 = new WebSocket(`ws://127.0.0.1:${deskPort}/api/agui/ws`, {
      headers: { authorization: `Bearer ${secondDevice.token}` },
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
        headers: { authorization: `Bearer ${firstDevice.token}` },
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
      expect(env.hub.activeCount(firstDevice.deviceId)).toBe(2); // 1 WS + 1 SSE
      expect(env.hub.activeCount(secondDevice.deviceId)).toBe(1); // 1 WS
    });

    // 1. Revoking Device 1 immediately closes D1's WS (4403) and aborts D1's SSE, while D2, localWs, and PeerLink stay open!
    const revoke1 = await env.dispatch(
      new Request(`http://127.0.0.1/api/v1/devices/${firstDevice.deviceId}/revoke`, {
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

  it("forwards typed deviceAuthority on POST /api/v1/messages and sessionQueue without local-operator/admin impersonation", async () => {
    const env = await setupNode();
    await env.dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ enabled: true, carrierMode: "direct" }),
      }),
    );
    const { deviceId, sessionId, token } = await env.pairAndVerify("R2 Desktop");
    await env.dispatch(
      new Request(`http://127.0.0.1/api/v1/devices/${deviceId}/grants`, {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          scopes: ["read", "message", "operate"],
          resources: {
            agentIds: ["a_triage"],
            threadIds: ["t_design"],
            operateActions: ["stop"],
          },
          operateTtlMs: 60_000,
        }),
      }),
    );

    const observedIpcCallers: DaemonIpcCaller[] = [];
    const r2Dispatch = makeDispatch({
      db: async () => env.db,
      canonicalDb: () => env.db,
      authMode: "local-operator",
      now: env.getClock,
      nodeSigningIdentity: () => env.signing,
      deviceSessionHub: env.hub,
      remoteAddress: "127.0.0.1",
      requireLocalSocket: true,
      commandIngress: {
        ...env.commandIngress,
        daemonCommand: async (kind, params, caller) => {
          observedIpcCallers.push(caller);
          if (kind === "message.post.send") {
            return { messageId: "m_r2_1", fanout: 1 };
          }
          return { kind, params };
        },
      },
    });

    const msgRes = await r2Dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/messages", {
        method: "POST",
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
        body: JSON.stringify({ to: { verb: "dm", name: "triage" }, body: "hello via R2" }),
      }),
    );
    expect(msgRes.status).toBe(201);
    expect(observedIpcCallers).toHaveLength(1);
    expect(observedIpcCallers[0]).toMatchObject({
      kind: "human",
      locality: "external",
      access: "device",
      tier: "agent",
      principalId: `device:${deviceId}`,
      sessionId,
      runtimeId: sessionId,
      deviceAuthority: {
        deviceId,
        sessionId,
        keyEpoch: env.signing.keyEpoch,
        policyRevision: 1,
        grantRevision: 2,
      },
    });
    expect(observedIpcCallers[0]?.clientKey).toBeUndefined();
    expect(observedIpcCallers[0]?.agentId).toBeUndefined();

    // sessionQueue MUST pass typed deviceAuthority caller (never local-operator/admin) and require operate+stop+agentId.
    const queueIpcCallers: DaemonIpcCaller[] = [];
    const fakeDaemonQuery = vi.fn(async (_method: string, _params: unknown, caller: DaemonIpcCaller) => {
      queueIpcCallers.push(caller);
      return { status: 200, body: { ok: true } };
    }) as never;

    const cancelOk = await handleConversationQueuePost(
      new Request("https://node.remote.egregorelabs.io/api/conversation/prompt", {
        method: "POST",
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
        body: JSON.stringify({
          action: "cancel",
          agentId: "a_triage",
          commandId: "cmd_1",
          expectedRevision: 1,
          clientMutationId: "cm_r2_1",
        }),
      }),
      {
        getIdentityDb: async () => env.db,
        canonicalDb: () => env.db,
        now: env.getClock,
        daemonQuery: fakeDaemonQuery,
      },
    );
    expect(cancelOk.status).toBe(200);
    expect(queueIpcCallers).toHaveLength(1);
    expect(queueIpcCallers[0]).toMatchObject({
      tier: "agent",
      locality: "external",
      access: "device",
      deviceAuthority: {
        deviceId,
        sessionId,
        grantRevision: 2,
      },
    });
    expect(queueIpcCallers[0]?.sessionId).not.toBe("local-operator");

    // Non-cancel queue mutation (edit/redirect_now) is rejected 403 operate_action_not_granted.
    const editDenied = await handleConversationQueuePost(
      new Request("https://node.remote.egregorelabs.io/api/conversation/prompt", {
        method: "POST",
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
        body: JSON.stringify({
          action: "edit",
          agentId: "a_triage",
          commandId: "cmd_1",
          expectedRevision: 1,
          text: "edited",
          clientMutationId: "cm_r2_2",
        }),
      }),
      {
        getIdentityDb: async () => env.db,
        canonicalDb: () => env.db,
        now: env.getClock,
        daemonQuery: fakeDaemonQuery,
      },
    );
    expect(editDenied.status).toBe(403);
    expect(await editDenied.json()).toMatchObject({ error: { code: "operate_action_not_granted" } });

    // Queue read on eventsAfter is rejected 403 resource_not_granted; scoped queue read uses deviceAuthority caller.
    const globalQueueDenied = await handleConversationQueueGet(
      new Request("https://node.remote.egregorelabs.io/api/conversation/prompt?eventsAfter=0", {
        headers: { authorization: `Bearer ${token}` },
      }),
      { getIdentityDb: async () => env.db, canonicalDb: () => env.db, now: env.getClock, daemonQuery: fakeDaemonQuery },
    );
    expect(globalQueueDenied.status).toBe(403);
  });

  it("an authorized device queue must not fail fatally because global events are forbidden", async () => {
    const env = await setupNode();
    const enabled = await env.dispatch(new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
      method: "PUT",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ enabled: true, carrierMode: "direct" }),
    }));
    expect(enabled.ok).toBe(true);
    const { deviceId, token } = await env.pairAndVerify("T-1202 authorized device");
    const granted = await env.dispatch(new Request(`http://127.0.0.1/api/v1/devices/${deviceId}/grants`, {
      method: "PUT",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ scopes: ["read"], resources: { agentIds: ["a_triage"] } }),
    }));
    expect(granted.ok).toBe(true);

    const headers = { authorization: `Bearer ${token}` };
    const readQueue = (request: Request) => handleConversationQueueGet(request, {
      getIdentityDb: async () => env.db,
      canonicalDb: () => env.db,
      now: env.getClock,
      daemonQueueRead: async () => ({
        target: "triage", sessionId: "s_triage", seq: 1, revision: 1, commands: [], turnActive: false,
        steerCapability: SteerCapability.NativeSteer,
      }),
    });
    const globalDenied = await readQueue(new Request(
      "https://node.remote.egregorelabs.io/api/conversation/prompt?eventsAfter=0", { headers },
    ));
    expect(globalDenied.status).toBe(403);
    expect(await globalDenied.json()).toMatchObject({ error: { code: "resource_not_granted" } });

    const snapshots: unknown[] = [];
    const errors: Array<{ error: string; phase: unknown; fatal: unknown }> = [];
    const hub = new CommandQueueHub({
      commandQueueEventPollMs: 25,
      commandQueueObservationConnector: null,
      fetchHandler: readQueue,
    });
    const stop = hub.subscribe(
      new Request("https://node.remote.egregorelabs.io/api/agui/ws", { headers }),
      { name: "triage", agentId: "a_triage", expectedSessionId: "s_triage" },
      {
        onSnapshot: (snapshot: unknown) => snapshots.push(snapshot),
        onTransition: () => {},
        onRestored: () => {},
        onError: (error: string, details: Record<string, unknown>) => errors.push({
          error, phase: details.phase, fatal: details.fatal,
        }),
      },
    );
    try {
      await vi.waitFor(() => expect(snapshots).toEqual([expect.objectContaining({ sessionId: "s_triage" })]));
      // Allow several event poll intervals without requiring a global read after
      // the fix (the device must never be granted access to that endpoint).
      await new Promise((resolve) => setTimeout(resolve, 150));
      expect(errors.filter((error) => error.fatal === true)).toEqual([]);
    } finally {
      stop();
    }
  });

  it.each([false, true])("authorized device continues exact refreshes after global events 403 (first poll unavailable: %s)", async (firstPollUnavailable) => {
    const env = await setupNode();
    const enabled = await env.dispatch(new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
      method: "PUT",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ enabled: true, carrierMode: "direct" }),
    }));
    expect(enabled.ok).toBe(true);
    const { deviceId, token } = await env.pairAndVerify("T-1202 refresh+revoke device");
    const granted = await env.dispatch(new Request(`http://127.0.0.1/api/v1/devices/${deviceId}/grants`, {
      method: "PUT",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ scopes: ["read"], resources: { agentIds: ["a_triage"] } }),
    }));
    expect(granted.ok).toBe(true);

    let seq = 1;
    let globalPollCalls = 0;
    const headers = { authorization: `Bearer ${token}` };
    const readQueue = (request: Request) => {
      const url = new URL(request.url);
      if (url.searchParams.has("eventsAfter")) {
        globalPollCalls += 1;
        if (firstPollUnavailable && globalPollCalls === 1) {
          return Promise.resolve(Response.json({ error: "queue store loading" }, { status: 503 }));
        }
      }
      return handleConversationQueueGet(request, {
        getIdentityDb: async () => env.db,
        canonicalDb: () => env.db,
        now: env.getClock,
        daemonQueueRead: async () => ({
          target: "triage",
          sessionId: "s_triage",
          seq,
          revision: seq,
          commands: seq > 1
            ? [{ commandId: "cmd_2", text: "follow-up", mode: "queue", state: CommandQueueState.Queued, revision: seq, seq, createdAt: 100 }]
            : [],
          turnActive: false,
          steerCapability: SteerCapability.NativeSteer,
        }),
      });
    };

    const snapshots: Array<Record<string, unknown>> = [];
    const errors: Array<{ error: string; phase: unknown; fatal: unknown }> = [];
    const restored: number[] = [];
    const expectedPolls = firstPollUnavailable ? 2 : 1;
    const transientErrors = firstPollUnavailable
      ? [{ error: "queue store loading", phase: "events", fatal: false }]
      : [];
    const hub = new CommandQueueHub({
      commandQueueEventPollMs: 25,
      commandQueueObservationConnector: null,
      fetchHandler: readQueue,
    });
    const target = { name: "triage", agentId: "a_triage", expectedSessionId: "s_triage" };
    const stop = hub.subscribe(
      new Request("https://node.remote.egregorelabs.io/api/agui/ws", { headers }),
      target,
      {
        onSnapshot: (snapshot: unknown) => snapshots.push(snapshot as Record<string, unknown>),
        onTransition: () => {},
        onRestored: (seq: number) => restored.push(seq),
        onError: (error: string, details: Record<string, unknown>) => errors.push({
          error, phase: details.phase, fatal: details.fatal,
        }),
      },
    );
    try {
      await vi.waitFor(() => expect(snapshots).toHaveLength(1));
      await vi.waitFor(() => expect(globalPollCalls).toBe(expectedPolls));
      expect(errors).toEqual(transientErrors);

      // Exact-session queue updates keep arriving via refresh without retrying global events.
      seq = 2;
      hub.requestRefresh?.(target);
      await vi.waitFor(() => expect(snapshots.at(-1)?.seq).toBe(2));
      expect(globalPollCalls).toBe(expectedPolls);
      expect(errors).toEqual(transientErrors);
      // After a typed nonfatal queue.err, Lens keeps queue authority disabled
      // until it receives the explicit restore signal, even with fresh snapshots.
      await vi.waitFor(() => expect(restored).toHaveLength(firstPollUnavailable ? 1 : 0));

      // Revoking the device's grant for a_triage causes the next exact-session refresh to fail fatally.
      const revoked = await env.dispatch(new Request(`http://127.0.0.1/api/v1/devices/${deviceId}/grants`, {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ scopes: ["read"], resources: { agentIds: [] } }),
      }));
      expect(revoked.ok).toBe(true);
      seq = 3;
      hub.requestRefresh?.(target);
      await vi.waitFor(() =>
        expect(errors).toEqual([
          ...transientErrors,
          expect.objectContaining({ phase: "refresh", fatal: true }),
        ]),
      );
    } finally {
      stop();
    }
  });

  it("live grant revocation/narrowing, expiry/idle timers, and held-auth revocation race close WS/SSE with zero gap", async () => {
    const env = await setupNode();
    await env.dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ enabled: true, carrierMode: "direct" }),
      }),
    );
    const { deviceId, token } = await env.pairAndVerify("R3 Desktop");
    await env.dispatch(
      new Request(`http://127.0.0.1/api/v1/devices/${deviceId}/grants`, {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          scopes: ["read"],
          resources: { agentIds: ["a_triage", "a_other"] },
        }),
      }),
    );

    // 1. Live WS runtime subscription + SSE stream for a_triage: removing a_triage from grants immediately prunes/aborts!
    const ws = new FakeWsSocket();
    const unsubTargetAgent = vi.fn();
    const unsubOther = vi.fn();
    const wsHandle = handleWs(
      ws as never,
      new Request("https://node.remote.egregorelabs.io/api/agui/ws", {
        headers: { authorization: `Bearer ${token}` },
      }),
      {
        deviceDb: () => env.db,
        deviceSessionHub: env.hub,
        now: env.getClock,
        runtimeSnapshots: {
          subscribe: (_req: unknown, _subId: unknown, agentId: string) => ({
            close: agentId === "a_triage" ? unsubTargetAgent : unsubOther,
          }),
        } as never,
      },
    );
    cleanups.push(() => wsHandle.close(1000, "done"));

    ws.emit("message", JSON.stringify({ t: "runtime.subscribe", subscriptionId: "sub_triage", agentId: "a_triage" }));
    ws.emit("message", JSON.stringify({ t: "runtime.subscribe", subscriptionId: "sub_other", agentId: "a_other" }));
    await vi.waitFor(() => expect(env.hub.activeCount(deviceId)).toBe(1));

    const sseRes = await observeScoped(
      new Request("https://node.remote.egregorelabs.io/api/agui/observe?dm=triage", {
        headers: { authorization: `Bearer ${token}` },
      }),
      { canonicalDb: () => env.db, getWriteDb: async () => env.db, deviceSessionHub: env.hub, now: env.getClock },
    );
    expect(sseRes.status).toBe(200);
    const sseReader = sseRes.body!.getReader();
    cleanups.push(() => sseReader.cancel());
    const sseReady = await sseReader.read();
    expect(sseReady.done).toBe(false);
    await vi.waitFor(() => expect(env.hub.activeCount(deviceId)).toBe(2));

    // Narrow grants: remove a_triage (keep a_other and read).
    await env.dispatch(
      new Request(`http://127.0.0.1/api/v1/devices/${deviceId}/grants`, {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          scopes: ["read"],
          resources: { agentIds: ["a_other"] },
        }),
      }),
    );
    await vi.waitFor(() => expect(unsubTargetAgent).toHaveBeenCalledTimes(1));
    expect(unsubOther).not.toHaveBeenCalled();
    expect(ws.sent.some((m) => m.includes("device_grants_changed") && m.includes("sub_triage"))).toBe(true);
    expect(ws.closed).toBeNull();
    // SSE bound to dm=triage aborts immediately!
    const sseEnded = await sseReader.read();
    expect(sseEnded.done).toBe(true);

    // Removing "read" scope immediately closes the open WS with 4403 device_grants_changed.
    await env.dispatch(
      new Request(`http://127.0.0.1/api/v1/devices/${deviceId}/grants`, {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          scopes: [],
          resources: { agentIds: ["a_other"] },
        }),
      }),
    );
    await wsHandle.closed;
    expect(ws.closed).toEqual({ code: 4403, reason: "device_grants_changed" });
    expect(env.hub.activeCount(deviceId)).toBe(0);

    // 2. Hub idle timeout / expiry timer closes WS with 4403.
    await env.dispatch(
      new Request(`http://127.0.0.1/api/v1/devices/${deviceId}/grants`, {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ scopes: ["read"], resources: { agentIds: ["a_triage"] } }),
      }),
    );
    const timerWs = new FakeWsSocket();
    const timerClosed = vi.fn();
    const reg = env.hub.register(
      deviceId,
      (code, reason) => {
        timerClosed(code, reason);
        timerWs.close(code, reason);
      },
      { sessionId: "dvs_timer", idleTimeoutMs: 25, now: env.getClock },
    );
    cleanups.push(() => reg());
    await vi.waitFor(() => expect(timerClosed).toHaveBeenCalledWith(4403, "device_session_idle_timeout"));

    // 3. Held-auth revocation race: pause deviceDb check, revoke device while auth is held -> closes 4403 with zero hub handles left!
    let releaseSecondDbRead!: () => void;
    const secondReadGate = new Promise<void>((resolve) => {
      releaseSecondDbRead = resolve;
    });
    let dbCalls = 0;
    const raceWs = new FakeWsSocket();
    const raceHandle = handleWs(
      raceWs as never,
      new Request("https://node.remote.egregorelabs.io/api/agui/ws", {
        headers: { authorization: `Bearer ${token}` },
      }),
      {
        deviceDb: async () => {
          dbCalls += 1;
          if (dbCalls === 2) {
            await secondReadGate;
          }
          return env.db;
        },
        deviceSessionHub: env.hub,
        now: env.getClock,
      },
    );
    await vi.waitFor(() => expect(dbCalls).toBe(2));
    // Revoke device while auth is paused right after hub.register (before 2nd DB check completes).
    await env.dispatch(
      new Request(`http://127.0.0.1/api/v1/devices/${deviceId}/revoke`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ reason: "race_revoked" }),
      }),
    );
    releaseSecondDbRead();
    await raceHandle.closed;
    expect(raceWs.closed).toEqual({ code: 4403, reason: "device_revoked" });
    expect(env.hub.activeCount(deviceId)).toBe(0);
  });

  it("enforces deny-wins over allow, WS direct_harness_input_forbidden, granular operate actions, and >24h operate TTL refusal", async () => {
    const env = await setupNode();
    await env.dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ enabled: true, carrierMode: "direct" }),
      }),
    );
    const { deviceId, token } = await env.pairAndVerify("R4 Desktop");

    // >24h operateTtlMs MUST be rejected (400 invalid_operate_ttl).
    const badTtlRes = await env.dispatch(
      new Request(`http://127.0.0.1/api/v1/devices/${deviceId}/grants`, {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          scopes: ["read", "operate"],
          resources: { agentIds: ["a_triage"], operateActions: ["stop"] },
          operateTtlMs: 25 * 60 * 60 * 1000,
        }),
      }),
    );
    expect(badTtlRes.status).toBe(400);
    expect(await badTtlRes.json()).toMatchObject({ error: { code: "invalid_operate_ttl" } });

    // Deny ALWAYS wins over allow, and operateActions: ["resume"] does NOT permit "stop" (interrupt).
    await env.dispatch(
      new Request(`http://127.0.0.1/api/v1/devices/${deviceId}/grants`, {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          scopes: ["read", "message", "operate"],
          resources: {
            agentIds: ["a_triage", "a_other"],
            denyAgentIds: ["a_triage"],
            threadIds: ["t_design"],
            denyThreadIds: ["t_design"],
            operateActions: ["resume"],
          },
          operateTtlMs: 1_000,
        }),
      }),
    );

    const deniedAgentRead = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/agents/a_triage", {
        headers: { authorization: `Bearer ${token}` },
      }),
    );
    expect(deniedAgentRead.status).toBe(403);
    expect(await deniedAgentRead.json()).toMatchObject({ error: { code: "resource_not_granted" } });

    const deniedThreadPost = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/messages", {
        method: "POST",
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
        body: JSON.stringify({ to: { verb: "post", thread: "design" }, body: "blocked by deny" }),
      }),
    );
    expect(deniedThreadPost.status).toBe(403);
    expect(await deniedThreadPost.json()).toMatchObject({ error: { code: "resource_not_granted" } });

    // Operate action mismatch: resume is granted, stop (interrupt) is NOT.
    const stopDenied = await handleConversationInterruptPost(
      new Request("https://node.remote.egregorelabs.io/api/conversation/interrupt", {
        method: "POST",
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
        body: JSON.stringify({ name: "other", agentId: "a_other", expectedSessionId: "s_other", clientMessageId: "stop_m1" }),
      }),
      { getWriteDb: async () => env.db, canonicalDb: () => env.db, commandIngress: env.commandIngress, now: env.getClock },
    );
    expect(stopDenied.status).toBe(403);
    expect(await stopDenied.json()).toMatchObject({ error: { code: "operate_action_not_granted" } });

    // Grant stop on a_triage with short 1s TTL, then expire clock -> operate_expired!
    await env.dispatch(
      new Request(`http://127.0.0.1/api/v1/devices/${deviceId}/grants`, {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          scopes: ["read", "message", "operate"],
          resources: {
            agentIds: ["a_triage"],
            operateActions: ["stop"],
          },
          operateTtlMs: 1_000,
        }),
      }),
    );
    env.setClock(env.getClock() + 2_000);
    const expiredOp = await handleConversationInterruptPost(
      new Request("https://node.remote.egregorelabs.io/api/conversation/interrupt", {
        method: "POST",
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
        body: JSON.stringify({ name: "triage", agentId: "a_triage", expectedSessionId: "s_triage", clientMessageId: "stop_exp" }),
      }),
      { getWriteDb: async () => env.db, canonicalDb: () => env.db, commandIngress: env.commandIngress, now: env.getClock },
    );
    expect(expiredOp.status).toBe(403);
    expect(await expiredOp.json()).toMatchObject({ error: { code: "operate_expired" } });

    // WS session input, WS steer, and WS harness slash command MUST all return direct_harness_input_forbidden.
    const ws = new FakeWsSocket();
    const wsHandle = handleWs(
      ws as never,
      new Request("https://node.remote.egregorelabs.io/api/agui/ws?session=triage&agentId=a_triage", {
        headers: { authorization: `Bearer ${token}` },
      }),
      {
        deviceDb: () => env.db,
        deviceSessionHub: env.hub,
        now: env.getClock,
        resolveHarness: async () => "claude",
        observe: async () =>
          new Response("event: ready\ndata: {}\n\n", {
            status: 200,
            headers: {
              "content-type": "text/event-stream",
              "x-nexus-agent-id": "a_triage",
              "x-nexus-agent-name": "triage",
              "x-nexus-session-id": "s_triage",
              "x-nexus-runtime-id": "r_triage",
            },
          }),
      },
    );
    cleanups.push(() => wsHandle.close(1000, "done"));

    ws.emit("message", JSON.stringify({ t: "input", text: "direct prompt", clientMessageId: "m_ws_1" }));
    ws.emit("message", JSON.stringify({ t: "steer", text: "direct steer", clientMessageId: "m_ws_2" }));
    ws.emit("message", JSON.stringify({ t: "command", name: "clear", agentId: "a_triage", expectedSessionId: "s_triage", clientCommandId: "c_ws_3" }));
    await vi.waitFor(() => expect(ws.sent.filter((s) => s.includes("direct_harness_input_forbidden")).length).toBe(3));
  });

  it("stop-only device allows session/cancel & interrupt/cancel, refuses set_config_option/set_mode/set_model/queued-model-switch/unknown/compact", async () => {
    const env = await setupNode();
    await env.dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ enabled: true, carrierMode: "direct" }),
      }),
    );
    const { deviceId, token } = await env.pairAndVerify("R4 ACP Device");
    await env.dispatch(
      new Request(`http://127.0.0.1/api/v1/devices/${deviceId}/grants`, {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          scopes: ["read", "operate"],
          resources: {
            agentIds: ["a_triage"],
            operateActions: ["stop"],
          },
          operateTtlMs: 60_000,
        }),
      }),
    );

    const acpCalls: Array<{ method: string }> = [];
    const r4Dispatch = makeDispatch({
      db: async () => env.db,
      canonicalDb: () => env.db,
      authMode: "local-operator",
      now: env.getClock,
      nodeSigningIdentity: () => env.signing,
      deviceSessionHub: env.hub,
      remoteAddress: "127.0.0.1",
      requireLocalSocket: true,
      sessionAcp: {
        state: async () => ({
          version: 1,
          binding: { agentId: "a_triage", sessionId: "s_triage", runtimeId: "r_triage" },
          backend: "acp",
          revision: 1,
          methods: ["session/cancel", "session/set_config_option", "session/set_mode"],
          session: { sessionId: "s_triage", configOptions: [] },
        }),
        call: async (_binding, method) => {
          acpCalls.push({ method });
          return { ok: true };
        },
      },
    });

    // Positive: session/cancel passes under stop-only grant.
    const cancelOk = await r4Dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/sessions/s_triage/acp?agentId=a_triage", {
        method: "POST",
        headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
        body: JSON.stringify({
          jsonrpc: "2.0",
          method: "session/cancel",
          params: { sessionId: "s_triage" },
        }),
      }),
    );
    expect(cancelOk.status).toBe(204);
    expect(acpCalls).toEqual([{ method: "session/cancel" }]);

    // Negative: undeclared ACP actions MUST be refused 403 operate_action_not_granted and never reach sessionAcp.call!
    for (const [method, params] of [
      ["session/set_config_option", { sessionId: "s_triage", configId: "effort", value: "high" }],
      ["session/set_mode", { sessionId: "s_triage", modeId: "code" }],
      ["session/set_model", { sessionId: "s_triage", modelId: "claude-opus" }],
      [QUEUE_MODEL_SWITCH, { sessionId: "s_triage", modelId: "claude-opus" }],
      ["session/unknown_op", { sessionId: "s_triage" }],
    ] as const) {
      const denied = await r4Dispatch(
        new Request("https://node.remote.egregorelabs.io/api/v1/sessions/s_triage/acp?agentId=a_triage", {
          method: "POST",
          headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
          body: JSON.stringify({
            jsonrpc: "2.0",
            id: 1,
            method,
            params,
          }),
        }),
      );
      expect(denied.status).toBe(403);
      expect(await denied.json()).toMatchObject({
        error: { code: "operate_action_not_granted" },
      });
    }
    expect(acpCalls).toHaveLength(1);

    // WS gateway commands other than interrupt (e.g. compact, send_now) MUST also be refused operate_action_not_granted.
    const ws = new FakeWsSocket();
    const wsHandle = handleWs(
      ws as never,
      new Request("https://node.remote.egregorelabs.io/api/agui/ws?session=triage&agentId=a_triage", {
        headers: { authorization: `Bearer ${token}` },
      }),
      {
        deviceDb: () => env.db,
        deviceSessionHub: env.hub,
        now: env.getClock,
        resolveHarness: async () => "claude",
        observe: async () =>
          new Response("event: ready\ndata: {}\n\n", {
            status: 200,
            headers: {
              "content-type": "text/event-stream",
              "x-nexus-agent-id": "a_triage",
              "x-nexus-agent-name": "triage",
              "x-nexus-session-id": "s_triage",
              "x-nexus-runtime-id": "r_triage",
            },
          }),
      },
    );
    cleanups.push(() => wsHandle.close(1000, "done"));

    ws.emit(
      "message",
      JSON.stringify({
        t: "command",
        name: "compact",
        agentId: "a_triage",
        expectedSessionId: "s_triage",
        clientCommandId: "c_ws_compact",
      }),
    );
    ws.emit(
      "message",
      JSON.stringify({
        t: "command",
        name: "send_now",
        agentId: "a_triage",
        expectedSessionId: "s_triage",
        clientCommandId: "c_ws_send_now",
      }),
    );
    await vi.waitFor(() =>
      expect(ws.sent.filter((s) => s.includes("operate_action_not_granted")).length).toBe(2),
    );
  });

  it("commits local reductions and closes WS (4403) + aborts SSE BEFORE held/failing Core sync resolves, keeps local admin & peer links open, and reconciles on recovery", async () => {
    const env = await setupNode();

    // Start a real PeerLinkManager peer link and a local WS so we assert both remain 100% unaffected.
    const peerFolder = await mkdtemp(join(tmpdir(), "nexus-t957-r3-peer-"));
    tempDirs.push(peerFolder);
    const peerDb = createClient({ url: pathToFileURL(join(peerFolder, "peer.db")).href });
    cleanups.push(() => peerDb.close());
    await migrateGatewayStore(peerDb);
    await applyGatewayDurableTestSchema(peerDb);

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

    let heldSync:
      | {
          resolve: () => void;
          reject: (err: Error) => void;
        }
      | null = null;
    let holdNextSync = false;
    let failSync = false;
    const syncedPolicies: Array<{ enabled: boolean; policyRevision: number }> = [];
    const syncedDevices: Array<{ deviceId: string; status: string; grantRevision: number; scopes: string[] }> = [];

    const syncDeviceAuthority: DeviceAuthoritySync = {
      async syncPolicy(params) {
        if (holdNextSync) {
          holdNextSync = false;
          await new Promise<void>((resolve, reject) => {
            heldSync = { resolve, reject };
          });
        }
        if (failSync) throw new Error("core daemon offline");
        syncedPolicies.push({ enabled: params.enabled, policyRevision: params.policyRevision });
      },
      async syncDevice(params) {
        if (holdNextSync) {
          holdNextSync = false;
          await new Promise<void>((resolve, reject) => {
            heldSync = { resolve, reject };
          });
        }
        if (failSync) throw new Error("core daemon offline");
        syncedDevices.push({
          deviceId: params.deviceId,
          status: params.status,
          grantRevision: params.grantRevision,
          scopes: [...params.scopes],
        });
      },
    };

    const rawTimingDispatch = makeDispatch({
      db: async () => env.db,
      canonicalDb: () => env.db,
      authMode: "local-operator",
      now: env.getClock,
      nodeSigningIdentity: () => env.signing,
      deviceSessionHub: env.hub,
      syncDeviceAuthority,
      remoteAddress: "127.0.0.1",
      requireLocalSocket: true,
      verifyLocalOperatorToken: async (tok) => tok === "nx_op_r3_timing",
      messagePost: {
        send: async () => ({ messageId: "m_r3_ok", fanout: 1 }),
      },
    });
    const r3Dispatch = (req: Request) => {
      const url = new URL(req.url);
      const isAdminPath =
        url.pathname.startsWith("/api/v1/devices") ||
        url.pathname === "/api/v1/admin/settings/remote-access";
      if (
        url.hostname === "127.0.0.1" &&
        isAdminPath &&
        !req.headers.has("authorization") &&
        !req.headers.has("cookie")
      ) {
        const headers = new Headers(req.headers);
        headers.set("x-nexus-operator-token", "nx_op_r3_timing");
        return rawTimingDispatch(new Request(req, { headers }));
      }
      return rawTimingDispatch(req);
    };

    const deskServer = createServer((_req, res) => {
      res.statusCode = 404;
      res.end();
    });
    const peerServer = createServer((_req, res) => {
      res.statusCode = 404;
      res.end();
    });
    const wss = await attachAguiWsUpgrade(deskServer, {
      fetchHandler: r3Dispatch,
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
    const invite = await peerManager.createInvite({
      node: "desk",
      mode: "owner",
      publicUrl: `http://127.0.0.1:${peerPort}`,
    });
    await deskManager.acceptInvite({ inviteCode: invite.inviteCode! });
    await vi.waitFor(async () => {
      expect((await deskManager.listLinks())[0]?.status).toBe("connected");
    });

    const localWs = new WebSocket(`ws://127.0.0.1:${deskPort}/api/agui/ws`);
    await new Promise<void>((resolve, reject) => {
      localWs.once("open", () => resolve());
      localWs.once("error", reject);
    });
    cleanups.push(() => {
      if (localWs.readyState === WebSocket.OPEN) localWs.close();
    });

    // Enable remote access, pair D1 and D2, grant read+message+operate on a_triage / t_design.
    await r3Dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ enabled: true, carrierMode: "direct" }),
      }),
    );
    const d1 = await env.pairAndVerify("R3 D1");
    const d2 = await env.pairAndVerify("R3 D2");
    for (const devId of [d1.deviceId, d2.deviceId]) {
      await r3Dispatch(
        new Request(`http://127.0.0.1/api/v1/devices/${devId}/grants`, {
          method: "PUT",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({
            scopes: ["read", "message", "operate"],
            resources: { agentIds: ["a_triage"], threadIds: ["t_design"], operateActions: ["stop"] },
            operateTtlMs: 60_000,
          }),
        }),
      );
    }

    const openStreams = async (token: string) => {
      const ws = new WebSocket(`ws://127.0.0.1:${deskPort}/api/agui/ws`, {
        headers: { authorization: `Bearer ${token}` },
      });
      const wsClosed = new Promise<{ code: number; reason: string }>((resolve) => {
        ws.once("close", (code, reason) => resolve({ code, reason: reason.toString() }));
      });
      await new Promise<void>((resolve, reject) => {
        ws.once("open", () => resolve());
        ws.once("error", reject);
      });
      const sseRes = await observeScoped(
        new Request("https://node.remote.egregorelabs.io/api/agui/observe?dm=triage", {
          headers: { authorization: `Bearer ${token}` },
        }),
        { canonicalDb: () => env.db, getWriteDb: async () => env.db, deviceSessionHub: env.hub, now: env.getClock },
      );
      expect(sseRes.status).toBe(200);
      const sseReader = sseRes.body!.getReader();
      expect((await sseReader.read()).done).toBe(false);
      cleanups.push(() => {
        ws.terminate();
        void sseReader.cancel();
      });
      return { ws, wsClosed, sseReader };
    };

    // --- Scenario A: Resource/Read grant removal with HELD then FAILING Core sync ---
    const streamsA = await openStreams(d1.token);
    holdNextSync = true;
    const narrowPromise = r3Dispatch(
      new Request(`http://127.0.0.1/api/v1/devices/${d1.deviceId}/grants`, {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          scopes: [],
          resources: { agentIds: [], threadIds: [], operateActions: [] },
        }),
      }),
    );
    await vi.waitFor(() => expect(heldSync).not.toBeNull());
    // WHILE Core sync is STILL HELD, WS closes 4403 and SSE aborts immediately!
    expect(await streamsA.wsClosed).toEqual({ code: 4403, reason: "device_grants_changed" });
    expect((await streamsA.sseReader.read()).done).toBe(true);

    // Reject held Core sync -> HTTP 200 synced:false, grants stay removed, no read/write succeeds!
    heldSync!.reject(new Error("core offline during narrow"));
    heldSync = null;
    const narrowRes = await narrowPromise;
    expect(narrowRes.status).toBe(200);
    expect(await narrowRes.json()).toMatchObject({ ok: true, synced: false, scopes: [] });
    expect((await r3Dispatch(new Request("https://node.remote.egregorelabs.io/api/v1/members", { headers: { authorization: `Bearer ${d1.token}` } }))).status).toBe(403);
    expect((await r3Dispatch(new Request("https://node.remote.egregorelabs.io/api/v1/messages", {
      method: "POST",
      headers: { authorization: `Bearer ${d1.token}`, "content-type": "application/json" },
      body: JSON.stringify({ to: { verb: "dm", name: "triage" }, body: "denied" }),
    }))).status).toBe(403);

    // --- Scenario B: Device revoke with HELD then FAILING Core sync ---
    // Re-grant d1 after sync recovers (also reconciles pending narrow!).
    const regrantRes = await r3Dispatch(
      new Request(`http://127.0.0.1/api/v1/devices/${d1.deviceId}/grants`, {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          scopes: ["read", "message"],
          resources: { agentIds: ["a_triage"], threadIds: ["t_design"] },
        }),
      }),
    );
    expect(regrantRes.status).toBe(200);

    const streamsB = await openStreams(d1.token);
    holdNextSync = true;
    const revokePromise = r3Dispatch(
      new Request(`http://127.0.0.1/api/v1/devices/${d1.deviceId}/revoke`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ reason: "r3_held_revoke" }),
      }),
    );
    await vi.waitFor(() => expect(heldSync).not.toBeNull());
    // WHILE Core sync is STILL HELD, WS closes 4403 device_revoked and SSE aborts immediately!
    expect(await streamsB.wsClosed).toEqual({ code: 4403, reason: "device_revoked" });
    expect((await streamsB.sseReader.read()).done).toBe(true);

    heldSync!.reject(new Error("core offline during revoke"));
    heldSync = null;
    const revokeRes = await revokePromise;
    expect(revokeRes.status).toBe(200);
    expect(await revokeRes.json()).toMatchObject({ ok: true, status: "revoked", synced: false });
    expect((await r3Dispatch(new Request("https://node.remote.egregorelabs.io/api/v1/members", { headers: { authorization: `Bearer ${d1.token}` } }))).status).toBe(401);
    expect((await r3Dispatch(new Request("https://node.remote.egregorelabs.io/api/v1/messages", {
      method: "POST",
      headers: { authorization: `Bearer ${d1.token}`, "content-type": "application/json" },
      body: JSON.stringify({ to: { verb: "dm", name: "triage" }, body: "revoked" }),
    }))).status).toBe(401);

    // --- Scenario C: Remote-access OFF with HELD then FAILING Core sync ---
    // Note: revoking d1 bumped policy_revision, so d2 obtains a fresh session at the new policy revision.
    const d2ChRes = await r3Dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/challenge", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ deviceId: d2.deviceId }),
      }),
    );
    const d2Ch = (await d2ChRes.json()) as {
      challengeId: string;
      challengeB64: string;
      nodeId: string;
      keyEpoch: number;
    };
    const d2VerifyRes = await r3Dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/device-auth/verify", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          deviceId: d2.deviceId,
          challengeId: d2Ch.challengeId,
          keyEpoch: d2Ch.keyEpoch,
          signatureB64: d2.key.sign(
            canonicalDeviceAuthPayload({
              nodeId: d2Ch.nodeId,
              deviceId: d2.deviceId,
              keyEpoch: d2Ch.keyEpoch,
              challengeB64: d2Ch.challengeB64,
            }),
          ),
        }),
      }),
    );
    const { token: d2FreshToken } = (await d2VerifyRes.json()) as { token: string };

    const streamsC = await openStreams(d2FreshToken);
    holdNextSync = true;
    const offPromise = r3Dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ enabled: false }),
      }),
    );
    await vi.waitFor(() => expect(heldSync).not.toBeNull());
    // WHILE Core sync is STILL HELD, D2 WS closes 4403 remote_access_disabled and SSE aborts immediately!
    expect(await streamsC.wsClosed).toEqual({ code: 4403, reason: "remote_access_disabled" });
    expect((await streamsC.sseReader.read()).done).toBe(true);

    heldSync!.reject(new Error("core offline during remote_access off"));
    heldSync = null;
    const offRes = await offPromise;
    expect(offRes.status).toBe(200);
    expect(await offRes.json()).toMatchObject({ enabled: false, synced: false });
    expect((await readRemoteAccessPolicy(env.db)).enabled).toBe(false);
    // New D2 read/write requests immediately denied 403 remote_access_disabled!
    expect((await r3Dispatch(new Request("https://node.remote.egregorelabs.io/api/v1/members", { headers: { authorization: `Bearer ${d2FreshToken}` } }))).status).toBe(403);
    expect((await r3Dispatch(new Request("https://node.remote.egregorelabs.io/api/v1/messages", {
      method: "POST",
      headers: { authorization: `Bearer ${d2FreshToken}`, "content-type": "application/json" },
      body: JSON.stringify({ to: { verb: "dm", name: "triage" }, body: "ra_off" }),
    }))).status).toBe(403);

    // Local operator admin, local WS, and PeerLinkManager remain 100% unaffected!
    expect((await r3Dispatch(new Request("http://127.0.0.1/api/v1/devices"))).status).toBe(200);
    expect(localWs.readyState).toBe(WebSocket.OPEN);
    const localPong = new Promise<string>((resolve) => {
      localWs.once("message", (msg) => resolve(String(msg)));
    });
    localWs.send(JSON.stringify({ t: "ping" }));
    expect(JSON.parse(await localPong)).toEqual({ t: "pong" });
    expect((await deskManager.listLinks())[0]?.status).toBe("connected");
    expect((await peerManager.listLinks())[0]?.status).toBe("connected");

    // When Core sync recovers, pending policy & revoked device sync automatically on next mutation/reconcile!
    failSync = false;
    const onAgain = await r3Dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ enabled: true }),
      }),
    );
    expect(onAgain.status).toBe(200);
    expect(syncedPolicies.some((p) => p.enabled === false)).toBe(true);
    expect(syncedDevices.some((d) => d.deviceId === d1.deviceId && d.status === "revoked")).toBe(true);
  });

  it("enforces exact chosen rights from single-call approval and refuses every request between bare approval and grants", async () => {
    const env = await setupNode();
    await env.dispatch(
      new Request("http://127.0.0.1/api/v1/admin/settings/remote-access", {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ enabled: true, carrierMode: "direct" }),
      }),
    );

    // 1. Single-call atomic approval with chosen rights: only chosen scopes and resources work from request #1.
    const atomicDev = await env.pairAndVerify("Chosen Rights Device", {
      scopes: ["read", "message"],
      resources: {
        agentIds: ["a_triage"],
        threadIds: ["t_design"],
      },
    });

    const allowedRead = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/agents/a_triage", {
        headers: { authorization: `Bearer ${atomicDev.token}` },
      }),
    );
    expect(allowedRead.status).toBe(200);

    const unchosenRead = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/agents/a_other", {
        headers: { authorization: `Bearer ${atomicDev.token}` },
      }),
    );
    expect(unchosenRead.status).toBe(403);
    expect(await unchosenRead.json()).toMatchObject({ error: { code: "resource_not_granted" } });

    const allowedMessage = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/messages", {
        method: "POST",
        headers: { authorization: `Bearer ${atomicDev.token}`, "content-type": "application/json" },
        body: JSON.stringify({ to: { verb: "dm", name: "triage" }, body: "allowed on triage" }),
      }),
    );
    expect(allowedMessage.status).toBe(201);

    const unchosenMessage = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/messages", {
        method: "POST",
        headers: { authorization: `Bearer ${atomicDev.token}`, "content-type": "application/json" },
        body: JSON.stringify({ to: { verb: "dm", name: "other" }, body: "blocked on other" }),
      }),
    );
    expect(unchosenMessage.status).toBe(403);
    expect(await unchosenMessage.json()).toMatchObject({ error: { code: "resource_not_granted" } });

    const unchosenOperate = await handleConversationInterruptPost(
      new Request("https://node.remote.egregorelabs.io/api/conversation/interrupt", {
        method: "POST",
        headers: { authorization: `Bearer ${atomicDev.token}`, "content-type": "application/json" },
        body: JSON.stringify({
          name: "triage",
          agentId: "a_triage",
          expectedSessionId: "s_triage",
          clientMessageId: "atomic_stop_1",
        }),
      }),
      { getWriteDb: async () => env.db, canonicalDb: () => env.db, commandIngress: env.commandIngress, now: env.getClock },
    );
    expect(unchosenOperate.status).toBe(403);

    // 2. Legacy two-step approval (no rights in /approve): between approval and PUT /grants,
    //    every HTTP, SSE observe, and WS request is refused (403 / 4403).
    const twoStepDev = await env.pairAndVerify("Two-Step Device");

    const preGrantRead = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/agents/a_triage", {
        headers: { authorization: `Bearer ${twoStepDev.token}` },
      }),
    );
    expect(preGrantRead.status).toBe(403);

    const preGrantMsg = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/messages", {
        method: "POST",
        headers: { authorization: `Bearer ${twoStepDev.token}`, "content-type": "application/json" },
        body: JSON.stringify({ to: { verb: "dm", name: "triage" }, body: "must fail before grants" }),
      }),
    );
    expect(preGrantMsg.status).toBe(403);

    const preGrantObserve = await observeScoped(
      new Request("https://node.remote.egregorelabs.io/api/agui/observe?dm=triage", {
        headers: { authorization: `Bearer ${twoStepDev.token}` },
      }),
      { canonicalDb: () => env.db, getWriteDb: async () => env.db, deviceSessionHub: env.hub, now: env.getClock },
    );
    expect(preGrantObserve.status).toBe(403);

    const ws = new FakeWsSocket();
    const wsHandle = handleWs(
      ws as never,
      new Request("https://node.remote.egregorelabs.io/api/agui/ws", {
        headers: { authorization: `Bearer ${twoStepDev.token}` },
      }),
      {
        deviceDb: () => env.db,
        deviceSessionHub: env.hub,
        now: env.getClock,
      },
    );
    cleanups.push(() => wsHandle.close(1000, "done"));
    await vi.waitFor(() => expect(ws.closed).toEqual({ code: 4403, reason: "scope_not_granted" }));

    // Step 2: once PUT /grants applies chosen rights, only the chosen resource/scope passes.
    const grantRes = await env.dispatch(
      new Request(`http://127.0.0.1/api/v1/devices/${twoStepDev.deviceId}/grants`, {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          scopes: ["read"],
          resources: { agentIds: ["a_triage"] },
        }),
      }),
    );
    expect(grantRes.status).toBe(200);

    const postGrantAllowed = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/agents/a_triage", {
        headers: { authorization: `Bearer ${twoStepDev.token}` },
      }),
    );
    expect(postGrantAllowed.status).toBe(200);

    const postGrantDenied = await env.dispatch(
      new Request("https://node.remote.egregorelabs.io/api/v1/agents/a_other", {
        headers: { authorization: `Bearer ${twoStepDev.token}` },
      }),
    );
    expect(postGrantDenied.status).toBe(403);
  });
});

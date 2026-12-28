// @vitest-environment node
// A live connection is authorized by the locality of its own socket, exactly like an HTTP request:
// at the upgrade, for every later frame, and for reads that another request's change sets off.
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";

import type { Client } from "@libsql/client";
import { afterEach, describe, expect, it, vi } from "vitest";
import { WebSocket } from "ws";

import { Kind, Tier } from "@shared/types";
import {
  currentSocketLocality,
  deriveSocketRequest,
  NON_LOCAL_SOCKET,
  runWithRequestLocality,
  runWithSocketLocality,
  type SocketLocalityContext,
} from "../auth/requestIdentity";
import { makeDispatch, type DispatchDeps } from "../httpApi/v1/$";
import { issueBearerToken } from "../identity/bearer";
import { createGatewayNowStore } from "../now/nowStore.mjs";
import { gatewayChangeBus } from "../store/changeBus";
import { createGatewayStore } from "../store/client";
import { applyGatewayDurableTestSchema } from "../store/tests/durableTestSchema";
import { attachAguiWsUpgrade } from "../agui/ws.mjs";
import { mintCredential } from "../identity/credentials";
import { attachHeadlessGatewayWs } from "./headless";

const OPERATOR = "nx_op_test_secret";
const LOOPBACK = { remoteAddress: "127.0.0.1", forwarded: false };
const REMOTE = "203.0.113.5";

const cleanups: Array<() => Promise<void> | void> = [];
afterEach(async () => { for (const cleanup of cleanups.splice(0).reverse()) await cleanup(); });

type Frame = Record<string, unknown>;

async function listen(server: Server): Promise<string> {
  await new Promise<void>((done) => server.listen(0, "127.0.0.1", done));
  cleanups.push(() => new Promise<void>((done) => { server.close(() => done()); server.closeAllConnections(); }));
  return `ws://127.0.0.1:${(server.address() as AddressInfo).port}`;
}

/** A server whose connections appear to come from `remoteAddress`. */
function serverSeenFrom(remoteAddress?: string): Server {
  const server = createServer();
  if (remoteAddress) {
    server.on("connection", (socket) => Object.defineProperty(socket, "remoteAddress", { value: remoteAddress }));
  }
  return server;
}

/** Pair a device with remote access on, as the enrollment leaves it. */
async function pairDevice(db: Client, role: "device" | "owner") {
  const now = Date.now();
  const deviceId = `dev_${role}`;
  const resources = {
    agentIds: ["a_one"], denyAgentIds: [], threadIds: [], denyThreadIds: [], projectIds: [], operateActions: [],
  };
  await db.batch([
    {
      sql: "INSERT OR REPLACE INTO gateway_remote_access_policy (id, enabled, policy_revision, updated_at) VALUES (1, 1, 1, ?)",
      args: [now],
    },
    {
      sql: `INSERT INTO gateway_owner_devices
              (device_id, label, device_kind, auth_kind, public_key_spki_b64, key_epoch, role, owner_name, status,
               grant_revision, resources_json, core_sync_pending, last_synced_grant_revision, created_at, approved_at)
            VALUES (?, 'phone', 'phone', 'ed25519', 'key', 1, ?, 'morgan', 'active', 1, ?, 0, 1, ?, ?)`,
      args: [deviceId, role, JSON.stringify(resources), now, now],
    },
    {
      sql: "INSERT INTO gateway_device_grants (device_id, scope, granted_at, updated_at) VALUES (?, 'read', ?, ?)",
      args: [deviceId, now, now],
    },
    {
      sql: `INSERT INTO gateway_device_sessions
              (session_id, token_hash, device_id, key_epoch, policy_revision, expires_at, created_at, last_activity_at)
            VALUES (?, ?, ?, 1, 1, ?, ?, ?)`,
      args: [`dvs_${role}`, `hash_${role}`, deviceId, now + 600_000, now, now],
    },
  ], "write");
  const { token } = await mintCredential(db, {
    kind: "device", principalId: deviceId, credentialId: `dvs_${role}`, ttlMs: 600_000, now,
  });
  return { authorization: `Bearer ${token}` };
}

/** The Gateway's own dispatcher with the production rule: local authority needs a proven socket. */
async function gateway(options: { remoteAddress?: string; acp?: unknown } = {}) {
  const db: Client = await createGatewayStore({ url: ":memory:" });
  cleanups.push(() => db.close());
  await applyGatewayDurableTestSchema(db);
  const dispatch = makeDispatch({
    db: async () => db,
    canonicalDb: () => db,
    authMode: "local-operator",
    requireLocalSocket: true,
    verifyLocalOperatorToken: async (token: string) => token === OPERATOR,
  } as DispatchDeps);
  const seen: Array<{ path: string; locality: SocketLocalityContext | undefined; status: number }> = [];
  const server = serverSeenFrom(options.remoteAddress);
  const sockets = await attachHeadlessGatewayWs(server, {
    canonicalDb: () => db,
    nowStore: createGatewayNowStore(),
    daemonFleetStatusEvents: null,
    ...(options.acp ? { acp: options.acp as never } : {}),
    fetchHandler: async (request) => {
      const path = new URL(request.url).pathname;
      const response = await dispatch(request);
      seen.push({ path, locality: currentSocketLocality(), status: response.status });
      return response;
    },
  });
  cleanups.push(() => sockets.shutdown());
  return { db, seen, sockets, url: await listen(server) };
}

async function connect(url: string, headers: Record<string, string>) {
  const ws = new WebSocket(url, { headers });
  const frames: Frame[] = [];
  ws.on("message", (raw) => frames.push(JSON.parse(String(raw)) as Frame));
  await new Promise<void>((done, fail) => { ws.once("open", () => done()); ws.once("error", fail); });
  cleanups.push(() => ws.terminate());
  const answer = async (frame: Frame, matches: (reply: Frame) => boolean) => {
    const from = frames.length;
    ws.send(JSON.stringify(frame));
    return vi.waitFor(() => {
      const reply = frames.slice(from).find(matches);
      if (!reply) throw new Error(`no answer to ${JSON.stringify(frame)}: ${JSON.stringify(frames)}`);
      return reply;
    });
  };
  return {
    frames,
    subscribe: (topic: string) => answer(
      { t: "subscribe", topic, afterSeq: 0 },
      (reply) => reply.topic === topic && (reply.t === "subscribe.ack" || reply.t === "subscribe.err"),
    ),
    unsubscribe: (topic: string) => ws.send(JSON.stringify({ t: "unsubscribe", topic })),
    runtimes: (subscriptionId: string, agentId: string) => answer(
      { t: "runtime.subscribe", subscriptionId, agentId },
      (reply) => reply.subscriptionId === subscriptionId,
    ),
  };
}

const operator = { authorization: `Bearer ${OPERATOR}` };

describe("live connection locality", () => {
  it("lets a local operator subscribe right after opening and later", async () => {
    const { url, seen } = await gateway();
    const client = await connect(`${url}/api/agui/ws`, operator);
    expect(await client.subscribe("evt.message.accepted")).toMatchObject({ t: "subscribe.ack" });
    await new Promise((done) => setTimeout(done, 50));
    client.unsubscribe("evt.message.accepted");
    expect(await client.subscribe("evt.message.accepted")).toMatchObject({ t: "subscribe.ack" });
    expect(await client.runtimes("r1", "*")).toMatchObject({ t: "runtime.snapshot" });
    expect(seen.length).toBeGreaterThan(1);
    for (const call of seen) expect(call).toMatchObject({ locality: LOOPBACK, status: 200 });
  });

  it("accepts the operator token header as well", async () => {
    const { url } = await gateway();
    const client = await connect(`${url}/api/agui/ws`, { "x-nexus-operator-token": OPERATOR });
    expect(await client.subscribe("evt.message.accepted")).toMatchObject({ t: "subscribe.ack" });
  });

  for (const [label, remoteAddress, headers] of [
    ["forwarded", undefined, { "x-forwarded-for": REMOTE }],
    ["non-loopback", REMOTE, {}],
  ] as const) {
    it(`refuses the operator token on a ${label} connection, whoever triggers the read`, async () => {
      const { url, seen } = await gateway(remoteAddress ? { remoteAddress } : {});
      const client = await connect(`${url}/api/agui/ws`, { ...operator, ...headers });
      expect(await client.subscribe("evt.message.accepted")).toMatchObject({ t: "subscribe.err" });
      expect(await client.runtimes("r1", "a_one")).toMatchObject({ t: "runtime.unavailable", reason: "unauthorized" });
      // A change published by a local request must not lend its locality to this connection.
      runWithSocketLocality(LOOPBACK, () => gatewayChangeBus.publish("runtime-snapshots"));
      await new Promise((done) => setTimeout(done, 50));
      expect(client.frames.some((frame) => frame.t === "runtime.snapshot" || frame.t === "subscribe.ack")).toBe(false);
      expect(seen.every((call) => call.status === 401)).toBe(true);
    });
  }

  it("refuses a wrong operator token on a local connection", async () => {
    const { url } = await gateway();
    const client = await connect(`${url}/api/agui/ws`, { authorization: "Bearer nx_op_wrong" });
    expect(await client.subscribe("evt.message.accepted")).toMatchObject({ t: "subscribe.err" });
  });

  it("keeps a local agent to the agents it may see", async () => {
    const { url, db } = await gateway();
    const token = async (agentId: string) => (await issueBearerToken({
      actor: {
        name: agentId, agentId, project: "default", kind: Kind.Agent, tier: Tier.Agent,
        scopes: ["agent:read", "message:read"], credentialFacet: "machine",
      },
      scopes: ["agent:read", "message:read"],
    }, { db, now: Date.now })).accessToken;
    await db.batch([
      "INSERT INTO identities_directory_v1 (agent_id, name, tier, status, updated_at) VALUES ('a_secret', 'secret', 'agent', 'active', 100)",
      `INSERT INTO identities_metadata_v1 (agent_id, metadata_json, revision, updated_at)
       VALUES ('a_secret', '{"ownerAgentId":"a_owner"}', 1, 100)`,
      `INSERT INTO core_shared_runtime_status_v1
         (runtime_id, session_id, agent_id, harness, mode, backend, status, started_at, updated_at)
       VALUES ('r_secret', 's_secret', 'a_secret', 'claude', 'headed', 'pty', 'online', 1000, 1000)`,
    ], "write");
    const transcript = "sys.session.s_secret.transcript";
    const subscribe = async (headers: Record<string, string>) =>
      (await connect(`${url}/api/agui/ws`, headers)).subscribe(transcript);
    const as = async (agentId: string) => ({ authorization: `Bearer ${await token(agentId)}` });
    expect(await subscribe(await as("a_foreign"))).toMatchObject({ t: "subscribe.err", error: "agent session access required" });
    expect(await subscribe(await as("a_secret"))).toMatchObject({ t: "subscribe.ack" });
    expect(await subscribe(operator)).toMatchObject({ t: "subscribe.ack" });
  });

  it("authorizes the ACP channel under the same socket", async () => {
    const localities: unknown[] = [];
    const authorize = async () => { localities.push(currentSocketLocality()); throw new Error("stop here"); };
    const { url } = await gateway({ acp: { authorize, connect: async () => { throw new Error("unused"); } } });
    await connect(`${url}/api/v1/agents/a_one/acp?expectedSessionId=s_one`, operator).catch(() => undefined);
    await vi.waitFor(() => expect(localities).toEqual([LOOPBACK]));
  });

  const tunnel = { remoteAddress: "tunnel:203.0.113.7", forwarded: false, tunnelPublicOrigin: "https://box.example" };

  /** A server whose upgrades arrive the way the tunnel client hands them over. */
  async function tunnelEdge(sockets: unknown, context: SocketLocalityContext | undefined) {
    const edge = createServer();
    edge.on("upgrade", (req, socket, head) => {
      const upgrade = () => (sockets as { handleTunneledUpgrade(...args: unknown[]): void })
        .handleTunneledUpgrade(req, socket, head, { publicOrigin: tunnel.tunnelPublicOrigin });
      if (context) runWithSocketLocality(context, upgrade);
      else upgrade();
    });
    return listen(edge);
  }

  it("accepts only device credentials over the tunnel, in the locality the tunnel set", async () => {
    const { sockets, seen } = await gateway();
    const url = await tunnelEdge(sockets, tunnel);
    await expect(connect(`${url}/api/agui/ws`, operator)).rejects.toThrow(/403/u);
    expect(seen).toEqual([]);
    await expect(connect(`${url}/api/agui/ws`, { authorization: "Bearer nx_dev_unknown_device" })).rejects.toThrow(/40[13]/u);
    expect(seen).toMatchObject([{ path: "/api/v1/whoami", locality: tunnel }]);
  });

  const unknownTunnel = { remoteAddress: "tunnel:unknown", forwarded: true, tunnelPublicOrigin: tunnel.tunnelPublicOrigin };
  for (const [label, context, expected] of [
    ["its tunnel's own context", tunnel, tunnel],
    ["a tunneled context when the upgrade had none", undefined, unknownTunnel],
    ["a tunneled context when the upgrade ran in a local request's", LOOPBACK, unknownTunnel],
  ] as const) {
    it(`keeps a paired device in ${label}, whoever triggers a read`, async () => {
      const { sockets, seen, db } = await gateway();
      await db.execute("INSERT INTO identities_directory_v1 (agent_id, name, tier, status, updated_at) VALUES ('a_one', 'one', 'agent', 'active', 100)");
      const device = await connect(`${await tunnelEdge(sockets, context)}/api/agui/ws`, await pairDevice(db, "device"));
      expect(await device.runtimes("r1", "a_one")).toMatchObject({ t: "runtime.snapshot", sequence: 1 });

      const beforeChange = seen.length;
      runWithSocketLocality(LOOPBACK, () => gatewayChangeBus.publish("runtime-snapshots"));
      await vi.waitFor(() => expect(device.frames).toContainEqual(
        expect.objectContaining({ t: "runtime.snapshot", sequence: 2 }),
      ));
      expect(seen.slice(beforeChange)).toMatchObject([{ path: "/api/v1/agents/a_one/runtimes", status: 200 }]);

      const beforeFrame = seen.length;
      expect(await device.subscribe("evt.message.accepted")).toBeDefined();
      expect(await device.runtimes("r2", "a_one")).toMatchObject({ t: "runtime.snapshot" });
      expect(seen.length).toBeGreaterThan(beforeFrame);
      for (const call of seen) expect(call).toMatchObject({ locality: expected, status: 200 });
    });
  }

  describe("terminal", () => {
    async function terminals(remoteAddress?: string) {
      const db: Client = await createGatewayStore({ url: ":memory:" });
      cleanups.push(() => db.close());
      await applyGatewayDurableTestSchema(db);
      const server = serverSeenFrom(remoteAddress);
      const sockets = await attachAguiWsUpgrade(server, {
        canonicalDb: () => db,
        authMode: "local-operator",
        verifyLocalOperatorToken: async (token: string) => token === OPERATOR,
      }) as { shutdown(): Promise<void> };
      cleanups.push(() => sockets.shutdown());
      return { db, sockets, url: await listen(server) };
    }
    const path = "/api/v1/agent-sessions/s_one/terminal";

    it("opens for a local operator", async () => {
      const { url } = await terminals();
      await connect(`${url}${path}`, operator);
    });

    it("refuses another machine that sends a localhost Host header", async () => {
      const { url } = await terminals(REMOTE);
      await expect(connect(`${url}${path}`, { ...operator, host: "localhost" })).rejects.toThrow(/401/u);
    });

    it("refuses a forwarded connection", async () => {
      const { url } = await terminals();
      await expect(connect(`${url}${path}`, { ...operator, "x-forwarded-for": REMOTE })).rejects.toThrow(/401/u);
    });

    it("opens for the owner's device over the tunnel, and not for the operator token", async () => {
      const { sockets, db } = await terminals();
      const edge = await tunnelEdge(sockets, tunnel);
      await connect(`${edge}${path}`, await pairDevice(db, "owner"));
      await expect(connect(`${edge}${path}`, operator)).rejects.toThrow(/403/u);
    });
  });

  it("never runs a request without a socket in the context of the one that triggers it", () => {
    const orphan = new Request("http://127.0.0.1/api/v1/whoami");
    const derived = deriveSocketRequest(orphan, "http://127.0.0.1/api/v1/runtimes");
    for (const request of [orphan, derived]) {
      expect(runWithSocketLocality(LOOPBACK, () => runWithRequestLocality(request, currentSocketLocality))).toBe(NON_LOCAL_SOCKET);
    }
  });
});

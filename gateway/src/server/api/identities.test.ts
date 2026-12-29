// @vitest-environment node
import { generateKeyPairSync } from "node:crypto";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { createGatewayStore } from "@server/store/client";
import { applyGatewayDurableTestSchema } from "@server/store/tests/durableTestSchema";
import { exportOwnerDevicesSnapshot, mergeReplicatedOwnerDevices } from "@server/devices/replication";
import { PeerLinkManager } from "@server/peer/manager";
import { parsePeerFrame, selectSharedOwnerEmail, type PeerAgentSnapshot } from "@server/peer/protocol";
import { PeerBusBridge } from "@server/peer/busBridge";
import {
  getPeerLink,
  insertPeerLink,
  renamePeerLink,
  replacePeerRemoteAgents,
  setPeerLinkStatus,
  shareThreadWithPeer,
  unshareThreadWithPeer,
} from "@server/peer/store";
import { Kind, Locality, Tier } from "@shared/types";

import { GatewayError, type ApiDeps, type GatewayCallerIdentity } from "./http";
import { getCachedLocalOwnerProfile, setCachedLocalOwnerProfile } from "./ownerProfile";
import { handle } from "./router";

const HERE = "11111111-1111-5111-8111-111111111111";
const DESK = "22222222-2222-5222-8222-222222222222";
const here = { id: HERE, name: "home", local: true };
const desk = { id: DESK, name: "desk", local: false };
const OWNER = "h_0123456789abcdef0123456789abcdef";

const caller: GatewayCallerIdentity = {
  name: "tester", project: "default", kind: Kind.Agent, locality: Locality.Local, tier: Tier.Agent,
  agentId: "a_tester", scopes: ["message:read", "message:send"],
};

type Local = { id: string; kind: string; name: string };
let local: Local[];
let db: Awaited<ReturnType<typeof createGatewayStore>>;
let sent: unknown[];
let toRemote: ReturnType<typeof vi.fn>;
let sharedPeers: () => Promise<Record<string, string> | undefined>;
let bridge: object | undefined;

const snapshot = (agentId: string, name: string) => ({
  agentId, name, harness: "claude", mode: "headless", presence: "online", active: true, startedAt: 1, updatedAt: 1,
}) as unknown as PeerAgentSnapshot;

/** Stands in for the daemon, with the same answers its own tests pin. */
async function daemonQuery(method: string, params: unknown) {
  const { name, id, kind, subject } = params as Record<string, string | undefined>;
  const fits = (row: Local) => kind === undefined || row.kind === kind;
  if (method === "identities.list") return { identities: local.filter(fits) };
  if (subject) {
    const owner = local.filter((row) => row.kind === "person");
    if (owner.length !== 1) throw new GatewayError(owner.length ? -32012 : -32003, "no single operator");
    return { matches: owner, exactId: true };
  }
  const byId = local.filter((row) => row.id === (id ?? name) && fits(row));
  if (id || byId.length) return { matches: byId, exactId: byId.length > 0 };
  return {
    matches: local.filter((row) => fits(row) && (row.name === name || (name === "operator" && row.kind === "person"))),
    exactId: false,
  };
}

const deps = () => ({
  canonicalDb: () => db,
  daemonQuery,
  peerLinks: () => ({ localNodeId: HERE, localNodeName: "home" }),
  peerBus: () => bridge,
  messagePost: { send: async (request: unknown) => { sent.push(request); return { messageId: "m_1" }; } },
  commands: { submit: async (kind: string, request: unknown) => { sent.push({ kind, request }); return { messageId: "m_2" }; } },
}) as unknown as ApiDeps;

const get = (path: string, query: Record<string, string>, as: GatewayCallerIdentity | undefined = caller) =>
  handle({ method: "GET", path, query, headers: {}, caller: as }, deps());
const resolve = (query: Record<string, string>, as?: GatewayCallerIdentity) =>
  get("/api/v1/identities/resolve", query, as);
const send = (to: object, extra: object = {}) => handle({
  method: "POST", path: "/api/v1/messages", query: {}, headers: {}, caller,
  body: { to: { verb: "route", ...to }, body: "hello", ...extra },
}, deps());

async function linkDesk(agents: PeerAgentSnapshot[] = [], ownerName = "robin") {
  await insertPeerLink(db, {
    node: "desk", direction: "outbound", url: "http://desk.test", remoteNodeId: DESK, ownerName,
    token: "nxlink_test_token_0123456789", approvalState: "approved",
  });
  await replacePeerRemoteAgents(db, "desk", agents);
  await setPeerLinkStatus(db, "desk", "connected", { resetRosterSync: false });
}

beforeEach(async () => {
  db = await createGatewayStore({ url: ":memory:" });
  await applyGatewayDurableTestSchema(db);
  sent = [];
  toRemote = vi.fn(async () => ({ messageId: "m_remote" }));
  sharedPeers = async () => undefined;
  bridge = {
    trySendRemoteDm: toRemote,
    assertSharedThreadReachable: async () => {
      const peers = await sharedPeers();
      return peers && { localThreadId: "t_plans", peers };
    },
    mirrorSharedThreadPostSync: async () => undefined,
  };
  local = [
    { id: OWNER, kind: "person", name: "morgan" },
    { id: "a_review", kind: "agent", name: "review" },
    { id: "a_design", kind: "agent", name: "design" },
    { id: "t_design", kind: "thread", name: "design" },
  ];
});

describe("identities on this computer", () => {
  it("answers found, ambiguous and not found, and never prefers a kind", async () => {
    expect(await resolve({ name: "review" })).toEqual({
      status: 200,
      body: { status: "found", route: { id: "a_review", kind: "agent", name: "review", node: here }, notChecked: [] },
    });
    expect((await resolve({ name: "design" })).body).toEqual({
      status: "ambiguous",
      choices: [
        { id: "a_design", kind: "agent", name: "design", node: here },
        { id: "t_design", kind: "thread", name: "design", node: here },
      ],
      notChecked: [],
    });
    expect((await resolve({ name: "design", kind: "thread" })).body).toMatchObject({ status: "found", route: { id: "t_design" } });
    expect((await resolve({ name: "nobody" })).body).toEqual({ status: "not_found", notChecked: [] });
  });

  it("looks up an ID among IDs only", async () => {
    expect((await resolve({ id: "a_review" })).body).toMatchObject({ status: "found", route: { name: "review" } });
    expect((await resolve({ id: "review" })).body).toEqual({ status: "not_found", notChecked: [] });
  });

  it("follows a rename by ID and drops the old name", async () => {
    local[1]!.name = "reviewer";
    expect((await resolve({ name: "review" })).body).toMatchObject({ status: "not_found" });
    expect((await resolve({ id: "a_review" })).body).toMatchObject({ route: { id: "a_review", name: "reviewer" } });
  });

  it("names the operator of this computer, or fails with a code", async () => {
    expect((await resolve({ subject: "operator" })).body).toMatchObject({ status: "found", route: { id: OWNER, kind: "person" } });
    local = [];
    expect(await resolve({ subject: "operator" })).toMatchObject({ status: 404, body: { error: { code: "operator_identity_missing" } } });
    local = [{ id: "h_1", kind: "person", name: "x" }, { id: "h_2", kind: "person", name: "y" }];
    expect(await resolve({ subject: "operator" })).toMatchObject({ status: 409, body: { error: { code: "operator_identity_ambiguous" } } });
  });

  it("refuses an unauthenticated caller, guests, linked computers and malformed questions", async () => {
    expect((await handle({ method: "GET", path: "/api/v1/identities", query: {}, headers: {} }, deps())).status).toBe(401);
    for (const access of ["guest", "peer", "peer:owner", "device"]) {
      expect((await resolve({ name: "review" }, { ...caller, access })).status).toBe(403);
      expect((await get("/api/v1/identities", {}, { ...caller, access })).status).toBe(403);
    }
    for (const query of [{}, { name: "a", id: "b" }, { name: "a", kind: "robot" }, { subject: "boss" }] as Record<string, string>[]) {
      expect((await resolve(query)).status).toBe(400);
    }
  });
});

describe("identities on linked computers", () => {
  it("reports the same name here and there as ambiguous, and a qualified name asks that computer", async () => {
    await linkDesk([snapshot("a_far", "review")]);
    const far = { id: "a_far", kind: "agent", name: "review", node: desk };
    expect((await resolve({ name: "review" })).body).toEqual({
      status: "ambiguous",
      choices: [{ id: "a_review", kind: "agent", name: "review", node: here }, far],
      notChecked: [],
    });
    for (const query of [{ name: "review@desk" }, { name: "review", node: "desk" }, { name: `review@${DESK}` }, { id: "a_far" }, { id: "a_far", node: DESK }] as Record<string, string>[]) {
      expect((await resolve(query)).body).toEqual({ status: "found", route: far, notChecked: [] });
    }
    expect((await resolve({ name: "review@home" })).body).toMatchObject({ route: { id: "a_review" } });
    expect((await resolve({ id: "a_review", node: "desk" })).body).toMatchObject({ status: "not_found" });
    expect((await get("/api/v1/identities", { kind: "agent" })).body).toEqual({
      identities: [
        { id: "a_review", kind: "agent", name: "review", node: here },
        { id: "a_design", kind: "agent", name: "design", node: here },
        far,
      ],
      notChecked: [],
    });
  });

  it("keeps the identity when a linked computer is renamed", async () => {
    await linkDesk([snapshot("a_far", "sender")]);
    await renamePeerLink(db, { fromLabel: "desk", toLabel: "office" });
    const route = { id: "a_far", kind: "agent", name: "sender", node: { ...desk, name: "office" } };
    expect((await resolve({ id: "a_far", node: DESK })).body).toMatchObject({ status: "found", route });
    expect((await resolve({ name: "sender@office" })).body).toMatchObject({ status: "found", route });
    expect((await resolve({ name: "sender@desk" })).body).toMatchObject({ status: "not_found" });
    await send({ kind: "agent", id: "a_far", nodeId: DESK });
    expect(toRemote.mock.calls[0]![0].to).toEqual({ verb: "dm", agentId: "a_far", name: "sender@office" });
  });

  it("says which computer it could not reach instead of plain not found", async () => {
    await linkDesk([snapshot("a_far", "sender")]);
    await setPeerLinkStatus(db, "desk", "disconnected");
    const notChecked = [{ ...desk, reason: "unreachable" }];
    expect((await resolve({ name: "nobody" })).body).toEqual({ status: "not_found", notChecked });
    expect((await resolve({ name: "sender" })).body).toMatchObject({ status: "found", route: { id: "a_far" }, notChecked });
  });

  it("never lets a remote agent called operator, or a claimed ID, stand for the operator here", async () => {
    await linkDesk([snapshot("a_fake", "operator"), snapshot(OWNER, "impostor"), snapshot("a_review", "clone")]);
    expect((await resolve({ name: "operator" })).body).toMatchObject({ status: "ambiguous", choices: [{ id: OWNER, node: here }, { id: "a_fake", node: desk }] });
    expect((await resolve({ subject: "operator" })).body).toMatchObject({ route: { id: OWNER, node: here } });
    expect((await resolve({ id: OWNER })).body).toMatchObject({ status: "found", route: { node: here } });
    expect((await resolve({ name: "operator@desk" })).body).toEqual({
      status: "ambiguous",
      choices: [{ id: "a_fake", kind: "agent", name: "operator", node: desk }],
      notChecked: [{ ...desk, reason: "person_id_not_shared" }],
    });
    expect((await resolve({ name: "robin@desk" })).body).toEqual({
      status: "not_found", notChecked: [{ ...desk, reason: "person_id_not_shared" }],
    });
    await send({ kind: "agent", id: "a_review", nodeId: HERE });
    expect(toRemote).not.toHaveBeenCalled();
    expect(sent).toEqual([{ to: { verb: "dm", agentId: "a_review" }, body: "hello" }]);
  });

  it("counts a shared thread once, and finds its copy when that computer is named", async () => {
    await linkDesk();
    local.push({ id: "t_plans", kind: "thread", name: "plans" });
    await shareThreadWithPeer(db, "plans", "desk", 1, "t_plans", "t_far_plans");
    expect((await resolve({ name: "plans" })).body).toMatchObject({ status: "found", route: { id: "t_plans", node: here } });
    expect((await resolve({ name: "plans@desk" })).body).toMatchObject({ status: "found", route: { id: "t_far_plans", node: desk } });
  });
});

describe("sending to a route", () => {
  it("addresses people and agents by ID, whatever a thread is called", async () => {
    await send({ kind: "person", id: OWNER, nodeId: HERE });
    await send({ kind: "agent", id: "a_review" }, { idempotencyKey: "k1", metadata: { relay: { source: "action-board", thread: "T-1/TH-1", author: "morgan" } } });
    expect(sent).toEqual([
      { to: { verb: "dm", agentId: OWNER }, body: "hello" },
      { to: { verb: "dm", agentId: "a_review" }, body: "hello", idempotencyKey: "k1", metadata: { relay: { source: "action-board", thread: "T-1/TH-1", author: "morgan" } } },
    ]);
  });

  it("posts to a thread under its current name, pinned to its ID", async () => {
    await db.execute("CREATE TABLE IF NOT EXISTS core_shared_threads_v1 (thread_id TEXT, name TEXT, archived_at INTEGER)");
    await db.execute("INSERT INTO core_shared_threads_v1 (thread_id, name, archived_at) VALUES ('t_plans', 'renamed', NULL)");
    local.push({ id: "t_plans", kind: "thread", name: "renamed" });
    expect((await send({ kind: "thread", id: "t_plans" })).status).toBe(201);
    expect(sent[0]).toMatchObject({ to: { verb: "post", thread: "renamed" }, expectedThreadId: "t_plans" });
    expect((await send({ kind: "thread", id: "t_gone" })).status).toBe(404);
  });

  it("reaches topics and groups, and refuses what it cannot address", async () => {
    await send({ kind: "topic", id: "builds" });
    await send({ kind: "group", id: "reviewers" });
    expect(sent).toMatchObject([
      { to: { verb: "publish", topic: "builds" } },
      { kind: "notification.send", request: { target: { kind: "group", group: "reviewers" }, body: "hello" } },
    ]);
    expect((await send({ kind: "group", id: "reviewers" }, { metadata: {} })).status).toBe(400);
    expect((await send({ kind: "agent", id: "a_far", nodeId: DESK })).status).toBe(404);
    expect((await send({ kind: "robot", id: "x" })).status).toBe(400);
  });

  it("does not let metadata name a sender", async () => {
    expect((await send({ kind: "agent", id: "a_review" }, { metadata: { from: "morgan" } })).status).toBe(400);
  });
});

describe("sending to a route on a linked computer", () => {
  const agent = { kind: "agent", id: "a_far", nodeId: DESK };
  const thread = { kind: "thread", id: "t_far_plans", nodeId: DESK };
  const OTHER = "33333333-3333-5333-8333-333333333333";

  /** The link moves to another label, and another computer takes the old one. */
  async function reuseLabel() {
    await renamePeerLink(db, { fromLabel: "desk", toLabel: "office" });
    await db.execute("DELETE FROM gateway_peer_retired_labels");
    await insertPeerLink(db, {
      node: "desk", direction: "outbound", url: "http://other.test", remoteNodeId: OTHER,
      token: "nxlink_test_token_9876543210", approvalState: "approved",
    });
    await replacePeerRemoteAgents(db, "desk", [snapshot("a_far", "sender"), snapshot("a_new", "sender")]);
  }

  async function sharePlans() {
    await linkDesk();
    await db.execute("CREATE TABLE IF NOT EXISTS core_shared_threads_v1 (thread_id TEXT, name TEXT, archived_at INTEGER)");
    await db.execute("INSERT INTO core_shared_threads_v1 (thread_id, name, archived_at) VALUES ('t_plans', 'plans', NULL)");
    local.push({ id: "t_plans", kind: "thread", name: "plans" });
    await shareThreadWithPeer(db, "plans", "desk", 1, "t_plans", "t_far_plans");
    sharedPeers = async () => ({ desk: "t_far_plans" });
  }

  it("takes only an exact ID, never a name at a computer", async () => {
    await linkDesk([snapshot("a_far", "sender")]);
    for (const id of ["sender@desk", "sender", "A_FAR"]) {
      expect((await send({ ...agent, id })).status).toBe(404);
    }
    expect(toRemote).not.toHaveBeenCalled();
    expect((await send(agent)).status).toBe(201);
    const link = await getPeerLink(db, "desk");
    expect(toRemote.mock.calls[0]![3]).toEqual({ peerWitness: { linkId: link!.linkId, nodeId: DESK } });
  });

  it("refuses instead of sending here when the bridge is missing or declines", async () => {
    await sharePlans();
    await replacePeerRemoteAgents(db, "desk", [snapshot("a_far", "sender")]);
    toRemote.mockResolvedValue(null);
    expect(await send(agent)).toMatchObject({ status: 503, body: { error: { code: "peer_unreachable" } } });
    bridge = undefined;
    for (const target of [agent, thread]) {
      expect(await send(target)).toMatchObject({ status: 503, body: { error: { code: "peer_unreachable" } } });
    }
    expect(sent).toEqual([]);
  });

  it("stays with the computer when its label is reused during the send", async () => {
    await linkDesk([snapshot("a_far", "sender")]);
    const real = new PeerBusBridge({
      manager: {
        localNodeName: "home", isPeerConnected: () => false, isPeerConnecting: () => false,
        currentLinkGeneration: () => 1,
      } as never,
      db: () => db,
      commands: { submit: async () => { throw new Error("no local send"); } },
    });
    toRemote.mockImplementation(async (...args: Parameters<PeerBusBridge["trySendRemoteDm"]>) => {
      await reuseLabel();
      return real.trySendRemoteDm(...args);
    });
    expect(await send(agent)).toMatchObject({ status: 201, body: { queued: true } });
    const outbox = await db.execute("SELECT peer_node, peer_node_id, target_agent_id FROM gateway_peer_dm_outbox");
    expect(outbox.rows).toMatchObject([{ peer_node: "office", peer_node_id: DESK, target_agent_id: "a_far" }]);
    expect(sent).toEqual([]);
  });

  it("posts to a linked thread only while exactly that share is a target", async () => {
    await sharePlans();
    expect((await send(thread)).status).toBe(201);
    expect(sent).toMatchObject([{
      to: { verb: "post", thread: "plans" }, expectedThreadId: "t_plans",
      metadata: { peerTargets: { originThreadId: "t_plans", peers: { desk: "t_far_plans" } } },
    }]);
    sent = [];

    // The share goes away while the send is on its way.
    sharedPeers = async () => { await unshareThreadWithPeer(db, "plans", "desk"); return undefined; };
    expect(await send(thread)).toMatchObject({ status: 409, body: { error: { code: "thread_not_shared" } } });
    // It was already gone.
    expect((await send(thread)).status).toBe(404);
    expect(sent).toEqual([]);
  });

  it("refuses a linked thread when only another computer or another thread remains", async () => {
    await sharePlans();
    sharedPeers = async () => ({ desk: "t_replacement" });
    expect((await send(thread)).status).toBe(409);
    sharedPeers = async () => { await reuseLabel(); return { desk: "t_far_plans" }; };
    expect((await send(thread)).status).toBe(409);
    expect(sent).toEqual([]);
  });
});

describe("owner profile API and peer email visibility", () => {
  it("allows only the local human operator and refreshes Gateway owner_name labels by ID on rename", async () => {
    await db.execute(
      `INSERT INTO gateway_owner_devices (
         device_id, label, device_kind, auth_kind, public_key_spki_b64, key_epoch,
         role, owner_agent_id, owner_name, status, created_at, approved_at
       ) VALUES ('dev_owner_1', 'Passkey', 'browser', 'webauthn_es256', 'pk', 1,
                 'owner', 'h_owner1', 'Old Name', 'active', 100, 100)`,
    );
    const localOperator: GatewayCallerIdentity = {
      name: "Old Name",
      project: "default",
      kind: Kind.Human,
      locality: Locality.Local,
      tier: Tier.Admin,
    };
    const adminAgent: GatewayCallerIdentity = {
      name: "helper",
      project: "default",
      kind: Kind.Agent,
      locality: Locality.Local,
      tier: Tier.Admin,
      agentId: "a_helper",
    };
    const remoteHuman: GatewayCallerIdentity = { ...localOperator, locality: Locality.External };
    const daemonQuery = vi.fn(async (method: string, params: unknown, _caller: GatewayCallerIdentity | undefined) => {
      const p = (params && typeof params === "object" ? params : {}) as Record<string, unknown>;
      if (method === "owner.profile.get") {
        return { ownerId: "h_owner1", name: "Old Name", email: "op@example.com", shareEmailWithPeers: false, updatedAtMs: 100 };
      }
      if (method === "owner.profile.update") {
        return {
          ownerId: "h_owner1",
          name: String(p.name ?? "Old Name"),
          email: p.email === undefined ? "op@example.com" : p.email,
          shareEmailWithPeers: Boolean(p.shareEmailWithPeers ?? false),
          updatedAtMs: 200,
          renamed: Boolean(p.name && p.name !== "Old Name"),
        };
      }
      throw new Error(`unexpected ${method}`);
    });
    const daemonQueryAdapter: NonNullable<ApiDeps["daemonQuery"]> = async <T = unknown>(
      method: string,
      params: unknown,
      caller: GatewayCallerIdentity | undefined,
    ): Promise<T> => (await daemonQuery(method, params, caller)) as T;
    const deps: ApiDeps = {
      db: () => { throw new Error("unused"); },
      commands: { submit: async () => { throw new Error("unused"); } },
      canonicalDb: async () => db,
      daemonQuery: daemonQueryAdapter,
    };

    for (const badCaller of [adminAgent, remoteHuman]) {
      expect((await handle({ method: "GET", path: "/api/v1/owner/profile", query: {}, headers: {}, caller: badCaller }, deps)).status).toBe(403);
      expect((await handle({ method: "PATCH", path: "/api/v1/owner/profile", query: {}, headers: {}, body: { name: "Hijack" }, caller: badCaller }, deps)).status).toBe(403);
    }
    expect(daemonQuery).not.toHaveBeenCalled();

    const got = await handle({ method: "GET", path: "/api/v1/owner/profile", query: {}, headers: {}, caller: localOperator }, deps);
    expect(got.status).toBe(200);
    expect(got.body).toMatchObject({ ownerId: "h_owner1", email: "op@example.com", shareEmailWithPeers: false });
    expect(selectSharedOwnerEmail(getCachedLocalOwnerProfile())).toBeUndefined();

    const patched = await handle(
      { method: "PATCH", path: "/api/v1/owner/profile", query: {}, headers: {}, body: { name: "New Name", shareEmailWithPeers: true }, caller: localOperator },
      deps,
    );
    expect(patched.status).toBe(200);
    const device = await db.execute("SELECT owner_name FROM gateway_owner_devices WHERE device_id = 'dev_owner_1'");
    expect(device.rows[0]?.owner_name).toBe("New Name");
    expect(selectSharedOwnerEmail(getCachedLocalOwnerProfile())).toBe("op@example.com");

    const optedOut = await handle(
      { method: "PATCH", path: "/api/v1/owner/profile", query: {}, headers: {}, body: { shareEmailWithPeers: false }, caller: localOperator },
      deps,
    );
    expect(optedOut.status).toBe(200);
    expect(selectSharedOwnerEmail(getCachedLocalOwnerProfile())).toBeUndefined();

    // Re-opt in, then verify revocation takes effect even when canonicalDb label sync fails.
    const reOptedIn = await handle(
      { method: "PATCH", path: "/api/v1/owner/profile", query: {}, headers: {}, body: { shareEmailWithPeers: true }, caller: localOperator },
      deps,
    );
    expect(reOptedIn.status).toBe(200);
    expect(selectSharedOwnerEmail(getCachedLocalOwnerProfile())).toBe("op@example.com");

    const failingLabelSyncDeps: ApiDeps = {
      ...deps,
      canonicalDb: async () => {
        throw new Error("canonicalDb unavailable");
      },
    };
    const failed = await handle(
      { method: "PATCH", path: "/api/v1/owner/profile", query: {}, headers: {}, body: { name: "Renamed Again", shareEmailWithPeers: false }, caller: localOperator },
      failingLabelSyncDeps,
    );
    expect(failed.status).toBe(500);
    expect(selectSharedOwnerEmail(getCachedLocalOwnerProfile())).toBeUndefined();

    setCachedLocalOwnerProfile(null);
  });

  it("gates live peer.owner on handshake, approval, and capability and orders owner_name updates monotonically", async () => {
    expect(parsePeerFrame(JSON.stringify({ t: "peer.owner", ownerName: "New Owner", ownerEmail: "op@example.com" }))).toEqual({
      t: "peer.owner",
      ownerName: "New Owner",
      ownerEmail: "op@example.com",
    });
    expect(parsePeerFrame(JSON.stringify({ t: "peer.owner", ownerName: "New Owner" }))).toEqual({
      t: "peer.owner",
      ownerName: "New Owner",
    });

    // Capability + handshake + approval gating for old/new vs new/new peers.
    const framesByPeer: Record<string, unknown[]> = { old: [], fresh: [], pending: [], noHandshake: [] };
    const makeConn = (node: string, overrides: Record<string, unknown>) => ({
      node,
      handshakeComplete: true,
      approvalState: "approved",
      capabilities: new Set(["roster", "session-proxy", "bus", "owner-profile"]),
      ws: {
        readyState: 1,
        send: (raw: string) => {
          framesByPeer[node]?.push(JSON.parse(raw));
        },
      },
      ...overrides,
    });
    const manager = new PeerLinkManager({
      db: async () => { throw new Error("unused"); },
      localNodeName: "home",
      localOwnerName: () => "New Owner",
    });
    const active = (manager as unknown as { active: Map<string, unknown> }).active;
    active.set("old", makeConn("old", { capabilities: new Set(["roster", "session-proxy", "bus"]) }));
    active.set("fresh", makeConn("fresh", {}));
    active.set("pending", makeConn("pending", { approvalState: "pending" }));
    active.set("noHandshake", makeConn("noHandshake", { handshakeComplete: false }));

    const sent = await manager.broadcastLocalOwnerProfile("New Owner");
    expect(sent).toBe(1);
    expect(framesByPeer.old).toEqual([]);
    expect(framesByPeer.pending).toEqual([]);
    expect(framesByPeer.noHandshake).toEqual([]);
    expect(framesByPeer.fresh).toEqual([{ t: "peer.owner", ownerName: "New Owner" }]);

    // Monotonic owner_name ordering across reconnect & delayed stale snapshots.
    const spkiB64 = generateKeyPairSync("ed25519").publicKey.export({ type: "spki", format: "der" }).toString("base64");
    const db = await createGatewayStore({ url: ":memory:" });
    await applyGatewayDurableTestSchema(db);
    await db.execute({
      sql: `INSERT INTO gateway_owner_devices
              (device_id, label, device_kind, auth_kind, public_key_spki_b64, key_epoch, grant_revision, role, owner_name, status, created_at, approved_at)
            VALUES
              ('dev_act', 'Passkey', 'desktop', 'ed25519', ?, 1, 2, 'owner', 'Old Owner', 'active', 100, 100),
              ('dev_rev', 'Old Key', 'desktop', 'ed25519', ?, 1, 2, 'owner', 'Old Owner', 'revoked', 100, 100)`,
      args: [spkiB64, spkiB64],
    });

    const base = {
      label: "Passkey",
      deviceKind: "desktop",
      authKind: "ed25519",
      publicKeySpkiB64: spkiB64,
      keyEpoch: 1,
      grantRevision: 2,
      role: "owner",
      status: "active",
      scopes: ["read", "message", "operate"],
      resources: { all: true },
      createdAt: 100,
      approvedAt: 100,
    };

    // Newer label (2000) advances active owner_name and ignores revoked tombstone.
    const first = await mergeReplicatedOwnerDevices(db, [
      { ...base, deviceId: "dev_act", ownerName: "New Owner", ownerNameUpdatedAt: 2000 },
      { ...base, deviceId: "dev_rev", ownerName: "New Owner", ownerNameUpdatedAt: 2000 },
    ]);
    expect(first.applied).toBe(1);

    // Offline peer reconnecting with stale/missing version or delayed old snapshot must NOT overwrite.
    const staleMissing = await mergeReplicatedOwnerDevices(db, [
      { ...base, deviceId: "dev_act", ownerName: "Old Owner" },
    ]);
    const staleOlder = await mergeReplicatedOwnerDevices(db, [
      { ...base, deviceId: "dev_act", ownerName: "Old Owner", ownerNameUpdatedAt: 1500 },
    ]);
    expect(staleMissing.applied).toBe(0);
    expect(staleOlder.applied).toBe(0);

    // Newer rename (3000) wins, and replaying delayed 2000 snapshot is rejected.
    const newer = await mergeReplicatedOwnerDevices(db, [
      { ...base, deviceId: "dev_act", ownerName: "Latest Owner", ownerNameUpdatedAt: 3000 },
    ]);
    const delayed = await mergeReplicatedOwnerDevices(db, [
      { ...base, deviceId: "dev_act", ownerName: "New Owner", ownerNameUpdatedAt: 2000 },
    ]);
    expect(newer.applied).toBe(1);
    expect(delayed.applied).toBe(0);

    const activeRow = (await db.execute("SELECT owner_name, grant_revision, status FROM gateway_owner_devices WHERE device_id = 'dev_act'")).rows[0];
    const revokedRow = (await db.execute("SELECT owner_name, status FROM gateway_owner_devices WHERE device_id = 'dev_rev'")).rows[0];
    expect(activeRow).toMatchObject({ owner_name: "Latest Owner", grant_revision: 2, status: "active" });
    expect(revokedRow).toMatchObject({ owner_name: "Old Owner", status: "revoked" });

    const exported = await exportOwnerDevicesSnapshot(db);
    expect(exported.find((d) => d.deviceId === "dev_act")).toMatchObject({
      ownerName: "Latest Owner",
      ownerNameUpdatedAt: 3000,
    });

    // Interleaved concurrent peer sync replies: both observe marker 3000 before either write batch
    // executes; 5000 commits first, then 4000 must NOT regress owner_name or marker.
    let markerReads = 0;
    let releaseBarrier!: () => void;
    const bothRead = new Promise<void>((resolve) => {
      releaseBarrier = resolve;
    });
    const origExecute = db.execute.bind(db);
    const origBatch = db.batch.bind(db);
    const origTransaction = db.transaction.bind(db);
    const interleavedDb = Object.create(db) as typeof db;
    interleavedDb.execute = (async (stmt: unknown, args?: unknown) => {
      const sql = typeof stmt === "string" ? stmt : (stmt as { sql: string }).sql;
      const res =
        args !== undefined
          ? await origExecute(stmt as string, args as Parameters<typeof db.execute>[1])
          : await origExecute(stmt as Parameters<typeof db.execute>[0]);
      if (sql.includes("FROM gateway_id_sequences")) {
        markerReads += 1;
        if (markerReads === 2) releaseBarrier();
        await bothRead;
      }
      return res;
    }) as typeof db.execute;
    let releaseSecondBatch!: () => void;
    const firstBatchDone = new Promise<void>((resolve) => {
      releaseSecondBatch = resolve;
    });
    interleavedDb.batch = (async (
      stmts: Parameters<typeof db.batch>[0],
      mode?: Parameters<typeof db.batch>[1],
    ) => {
      const firstArgs =
        typeof stmts[0] === "object" && stmts[0] !== null && "args" in stmts[0]
          ? (stmts[0] as { args?: unknown[] }).args
          : undefined;
      if (firstArgs?.[0] === "Owner 4000") {
        await firstBatchDone;
        return origBatch(stmts, mode);
      }
      const res = await origBatch(stmts, mode);
      releaseSecondBatch();
      return res;
    }) as typeof db.batch;
    const [hiRes, loRes] = await Promise.all([
      mergeReplicatedOwnerDevices(interleavedDb, [
        { ...base, deviceId: "dev_act", ownerName: "Owner 5000", ownerNameUpdatedAt: 5000 },
      ]),
      mergeReplicatedOwnerDevices(interleavedDb, [
        { ...base, deviceId: "dev_act", ownerName: "Owner 4000", ownerNameUpdatedAt: 4000 },
      ]),
    ]);
    expect(hiRes.applied).toBe(1);
    expect(loRes.applied).toBe(0);
    expect((await exportOwnerDevicesSnapshot(db)).find((d) => d.deviceId === "dev_act")).toMatchObject({
      ownerName: "Owner 5000",
      ownerNameUpdatedAt: 5000,
    });

    // Read failures on gateway_id_sequences must propagate instead of silently treating markers as 0.
    const failingDb = Object.create(db) as typeof db;
    failingDb.execute = (async (stmt: unknown, args?: unknown) => {
      const sql = typeof stmt === "string" ? stmt : (stmt as { sql: string }).sql;
      if (sql.includes("gateway_id_sequences")) throw new Error("marker read boom");
      return args !== undefined
        ? origExecute(stmt as string, args as Parameters<typeof db.execute>[1])
        : origExecute(stmt as Parameters<typeof db.execute>[0]);
    }) as typeof db.execute;
    failingDb.transaction = (async (mode?: Parameters<typeof db.transaction>[0]) => {
      const tx = await origTransaction(mode);
      const origTxExecute = tx.execute.bind(tx);
      tx.execute = (async (stmt: Parameters<typeof tx.execute>[0]) => {
        const sql = typeof stmt === "string" ? stmt : stmt.sql;
        if (sql.includes("gateway_id_sequences")) throw new Error("marker read boom");
        return origTxExecute(stmt);
      }) as typeof tx.execute;
      return tx;
    }) as typeof db.transaction;
    await expect(
      mergeReplicatedOwnerDevices(failingDb, [
        { ...base, deviceId: "dev_act", ownerName: "Should Fail", ownerNameUpdatedAt: 9000 },
      ]),
    ).rejects.toThrow("marker read boom");
    await expect(exportOwnerDevicesSnapshot(failingDb)).rejects.toThrow("marker read boom");

    // Revocation with a newer owner_name marker counts actual revoked sessions (0 and multiple).
    await db.execute({
      sql: `INSERT INTO gateway_owner_devices
              (device_id, label, device_kind, auth_kind, public_key_spki_b64, key_epoch, grant_revision, role, owner_name, status, created_at, approved_at)
            VALUES
              ('dev_zero', 'Zero Sess', 'desktop', 'ed25519', ?, 1, 1, 'owner', 'Old Zero', 'active', 100, 100),
              ('dev_multi', 'Multi Sess', 'desktop', 'ed25519', ?, 1, 1, 'owner', 'Old Multi', 'active', 100, 100)`,
      args: [spkiB64, spkiB64],
    });
    await db.execute({
      sql: `INSERT INTO gateway_device_sessions
              (session_id, token_hash, device_id, key_epoch, policy_revision, expires_at, created_at)
            VALUES
              ('sess_1', 'hash_1', 'dev_multi', 1, 1, 9999999999, 100),
              ('sess_2', 'hash_2', 'dev_multi', 1, 1, 9999999999, 100)`,
    });
    const revZero = await mergeReplicatedOwnerDevices(db, [
      { ...base, deviceId: "dev_zero", ownerName: "Rev Zero", ownerNameUpdatedAt: 6000, status: "revoked", revokedAt: 6000 },
    ]);
    const revMulti = await mergeReplicatedOwnerDevices(db, [
      { ...base, deviceId: "dev_multi", ownerName: "Rev Multi", ownerNameUpdatedAt: 6000, status: "revoked", revokedAt: 6000 },
    ]);
    expect(revZero.revokedSessions).toBe(0);
    expect(revMulti.revokedSessions).toBe(2);
    expect((await exportOwnerDevicesSnapshot(db)).find((d) => d.deviceId === "dev_zero")?.ownerNameUpdatedAt).toBe(6000);
    expect((await exportOwnerDevicesSnapshot(db)).find((d) => d.deviceId === "dev_multi")?.ownerNameUpdatedAt).toBe(6000);

    // Commutative convergence: (grant 3, name 4000) and (grant 2, name 5000) yield identical
    // exported ownerName, ownerNameUpdatedAt, grantRevision, scopes, and resources in both orders.
    const recGrant3Name4000 = {
      ...base,
      deviceId: "dev_comm",
      keyEpoch: 1,
      grantRevision: 3,
      resources: { agentIds: ["a_rev3"], threadIds: [], projectIds: [] },
      ownerName: "Grant 3 Name",
      ownerNameUpdatedAt: 4000,
    };
    const recGrant2Name5000 = {
      ...base,
      deviceId: "dev_comm",
      keyEpoch: 1,
      grantRevision: 2,
      resources: { agentIds: ["a_rev2"], threadIds: [], projectIds: [] },
      ownerName: "Rename 5000",
      ownerNameUpdatedAt: 5000,
    };
    const runOrder = async (firstRec: typeof recGrant3Name4000, secondRec: typeof recGrant2Name5000) => {
      const orderDb = await createGatewayStore({ url: ":memory:" });
      await applyGatewayDurableTestSchema(orderDb);
      await mergeReplicatedOwnerDevices(orderDb, [firstRec]);
      await mergeReplicatedOwnerDevices(orderDb, [secondRec]);
      const snap = (await exportOwnerDevicesSnapshot(orderDb)).find((d) => d.deviceId === "dev_comm");
      orderDb.close();
      return snap;
    };
    const grantFirst = await runOrder(recGrant3Name4000, recGrant2Name5000);
    const renameFirst = await runOrder(recGrant2Name5000, recGrant3Name4000);
    expect(grantFirst).toMatchObject({
      ownerName: "Rename 5000",
      ownerNameUpdatedAt: 5000,
      grantRevision: 3,
      scopes: ["read", "message", "operate"],
      resources: { agentIds: ["a_rev3"], threadIds: [], projectIds: [] },
    });
    expect(renameFirst).toEqual(grantFirst);
  });
});

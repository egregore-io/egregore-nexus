// @vitest-environment node
import { createServer } from "node:http";
import { applyGatewayDurableTestSchema } from "@server/store/tests/durableTestSchema";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import type { AddressInfo } from "node:net";
import type { Client } from "@libsql/client";
import { afterEach, describe, expect, it } from "vitest";

import { GatewayChangeBus } from "@server/store/changeBus";
import { createGatewayStore } from "@server/store/client";
import { PeerLinkManager } from "./manager";
import { NodeIdentityUnavailableError } from "./nodeIdentity";
import { PEER_WS_PATH } from "./protocol";
import {
  approveConsumedPeerInviteLinks,
  authenticateInboundPeerToken,
  commitFencedPeerThreadShare,
  consumeInboundPeerInvite,
  createPeerInvite,
  deletePeerLink,
  getPeerLink,
  getPeerSharedThread,
  insertPeerLink,
  isPeerAuthorizedForAgent,
  isPeerAuthorizedForThread,
  listPeerGrants,
  listProjectedRemoteAgents,
  revokePeerInvite,
  setPeerLinkApproval,
  upsertPeerGrant,
} from "./store";

const cleanups: Array<() => Promise<void>> = [];
afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

async function fixture(name = "home") {
  const dir = await mkdtemp(join(tmpdir(), `nexus-t994-${name}-`));
  const db = await createGatewayStore({ url: pathToFileURL(join(dir, "gateway.sqlite")).href });
  await applyGatewayDurableTestSchema(db);
  const manager = new PeerLinkManager({
    db: () => db,
    localNodeName: name,
    machineIdReader: () => `test-t994-${dir}`,
    localOwnerName: () => "operator",
    allowTalkMode: true,
    changeBus: new GatewayChangeBus(),
    reconnectInitialMs: 60,
    reconnectMaxMs: 150,
    rosterDebounceMs: 10,
  });
  cleanups.push(async () => {
    await manager.stop();
    db.close();
    await rm(dir, { recursive: true, force: true });
  });
  return { db, manager };
}

async function linked(db: Client, node = "remote", mode: "talk" | "owner" = "talk") {
  return insertPeerLink(db, {
    node, mode, direction: "inbound", token: `nxlink_test-t994-${node}-secret`,
  });
}

async function seedAgent(db: Client, name: string) {
  await db.execute({
    sql: `INSERT INTO identities (agent_id,name,tier,metadata_json,updated_at)
          VALUES (?,?,'agent',?,1)`,
    args: [`a_${name}`, name, JSON.stringify({ kind: "local.agent", defaultHarness: "other" })],
  });
}

async function node(name: string) {
  const base = await fixture(name);
  const server = createServer((_req, res) => { res.statusCode = 404; res.end(); });
  server.on("upgrade", (req, socket, head) => {
    if (new URL(req.url ?? "/", "http://127.0.0.1").pathname === PEER_WS_PATH) {
      void base.manager.handleUpgrade(req, socket, head);
    } else socket.destroy();
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  // Server closes after fixture manager closes its sockets (cleanups run in reverse order).
  const fixtureCleanup = cleanups.pop()!;
  cleanups.push(async () => {
    await base.manager.stop();
    await new Promise<void>((resolve) => server.close(() => resolve()));
    await fixtureCleanup();
  });
  await base.manager.start();
  return { ...base, url: `http://127.0.0.1:${(server.address() as AddressInfo).port}` };
}

async function waitFor(predicate: () => Promise<boolean>) {
  const deadline = Date.now() + 4_000;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  throw new Error("timed out waiting for linked peers");
}

describe("linked-node messaging policy", () => {
  it("still requires a local node UUID before persisting any invitation", async () => {
    const { db } = await fixture();
    const manager = new PeerLinkManager({
      db: () => db,
      localNodeName: "missing-id",
      allowTalkMode: true,
      machineIdReader: () => { throw new NodeIdentityUnavailableError("test OS machine identity unavailable"); },
    });
    await expect(manager.createInvite({ node: "remote", mode: "talk" }))
      .rejects.toMatchObject({ code: "node_identity_unavailable", status: 503 });
    expect((await db.execute("SELECT invite_id FROM gateway_peer_invites")).rows).toEqual([]);
    await manager.stop();
  });

  it("approves an own invite through the actual manager consume path and exports all local agents both ways", async () => {
    const host = await node("host");
    const guest = await node("guest");
    await seedAgent(host.db, "host-agent");
    await seedAgent(guest.db, "guest-agent");
    const invitation = await host.manager.createInvite({ node: "guest", mode: "talk", publicUrl: host.url });
    expect(invitation.inviteCode).toBeTruthy();
    const accepted = await guest.manager.acceptInvite({ inviteCode: invitation.inviteCode! });
    expect(accepted.link.approvalState).toBe("approved");
    await waitFor(async () =>
      host.manager.isPeerConnected("guest") && guest.manager.isPeerConnected("host") &&
      (await listProjectedRemoteAgents(host.db, { node: "guest" })).some((agent) => agent.agentId === "a_guest-agent") &&
      (await listProjectedRemoteAgents(guest.db, { node: "host" })).some((agent) => agent.agentId === "a_host-agent"),
    );
    expect((await getPeerLink(host.db, "guest"))?.approvalState).toBe("approved");
    expect((await getPeerLink(guest.db, "host"))?.approvalState).toBe("approved");
    expect(await listPeerGrants(host.db)).toEqual([]);
    expect(await listPeerGrants(guest.db)).toEqual([]);
    expect(await isPeerAuthorizedForAgent(host.db, { peerNode: "guest", agentId: "a_host-agent", capability: "dm" })).toBe(true);
    expect(await isPeerAuthorizedForAgent(guest.db, { peerNode: "host", agentId: "a_guest-agent", capability: "dm" })).toBe(true);
  });

  it("permits messaging without grants, ignoring historical revoked grants, while session and owner modes remain intact", async () => {
    const { db } = await fixture();
    const link = await linked(db);
    await upsertPeerGrant(db, { node: "remote", subjectKind: "agent", subjectId: "a_local", capabilities: ["dm"] });
    await db.execute("UPDATE gateway_peer_grants SET revoked_at=1");
    const agent = { peerNode: "remote", agentId: "a_local", expectedGeneration: link.generation };
    expect(await isPeerAuthorizedForAgent(db, { ...agent, capability: "dm" })).toBe(true);
    expect(await isPeerAuthorizedForAgent(db, { ...agent, capability: "session.read" })).toBe(false);
    expect(await isPeerAuthorizedForAgent(db, { ...agent, capability: "session.prompt" })).toBe(false);
    expect(await isPeerAuthorizedForAgent(db, { ...agent, capability: "session.hitl" })).toBe(false);
    await upsertPeerGrant(db, { node: "remote", subjectKind: "agent", subjectId: "a_local", capabilities: ["session.read"] });
    expect(await isPeerAuthorizedForAgent(db, { ...agent, capability: "session.read" })).toBe(true);
    const thread = { peerNode: "remote", threadName: "work", expectedGeneration: link.generation };
    expect(await isPeerAuthorizedForThread(db, { ...thread, capability: "thread.read" })).toBe(true);
    expect(await isPeerAuthorizedForThread(db, { ...thread, capability: "thread.post" })).toBe(true);
    expect(await isPeerAuthorizedForThread(db, { ...thread, capability: "thread.manage" })).toBe(false);
    await linked(db, "owner", "owner");
    expect(await isPeerAuthorizedForAgent(db, { peerNode: "owner", agentId: "a_local", capability: "session.hitl" })).toBe(true);
    expect(await isPeerAuthorizedForThread(db, { peerNode: "owner", threadName: "work", capability: "thread.manage" })).toBe(true);
  });

  it("keeps missing, removed, stale-generation, pending and refused links fenced", async () => {
    const { db } = await fixture();
    const link = await linked(db);
    const agent = { peerNode: "remote", agentId: "a_local", capability: "dm" as const };
    const thread = { peerNode: "remote", threadName: "work", capability: "thread.post" as const };
    expect(await isPeerAuthorizedForAgent(db, { ...agent, expectedGeneration: link.generation + 1 })).toBe(false);
    expect(await isPeerAuthorizedForThread(db, { ...thread, expectedGeneration: link.generation + 1 })).toBe(false);
    for (const state of ["pending", "refused"] as const) {
      await setPeerLinkApproval(db, "remote", state);
      expect(await isPeerAuthorizedForAgent(db, agent)).toBe(false);
      expect(await isPeerAuthorizedForThread(db, thread)).toBe(false);
    }
    await deletePeerLink(db, "remote");
    expect(await isPeerAuthorizedForAgent(db, agent)).toBe(false);
    expect(await isPeerAuthorizedForThread(db, thread)).toBe(false);
  });

  it("upgrades only old pending rows proven to come from a consumed own invite", async () => {
    const { db, manager } = await fixture();
    const invitation = await createPeerInvite(db, { node: "remote", mode: "talk", now: 1000 });
    const consumed = await consumeInboundPeerInvite(db, invitation.token, "remote", 1001, "home");
    expect(consumed?.approvalState).toBe("approved");
    await setPeerLinkApproval(db, "remote", "pending");
    await insertPeerLink(db, { node: "manual", direction: "inbound", mode: "talk", approvalState: "pending", token: "nxlink_manual-pending-secret" });
    await manager.start();
    expect((await getPeerLink(db, "remote"))?.approvalState).toBe("approved");
    expect((await getPeerLink(db, "manual"))?.approvalState).toBe("pending");
    await setPeerLinkApproval(db, "remote", "refused");
    await approveConsumedPeerInviteLinks(db);
    expect((await getPeerLink(db, "remote"))?.approvalState).toBe("refused");
  });

  it("does not upgrade revoked-invite or rotated-token rows and rejects revoked, reused and foreign-node invite tokens", async () => {
    const { db } = await fixture();
    const revoked = await createPeerInvite(db, { node: "revoked", mode: "talk", now: 1000 });
    expect(await revokePeerInvite(db, revoked.invite.inviteId, 1001)).toBe(true);
    expect(await consumeInboundPeerInvite(db, revoked.token, "revoked", 1002, "home")).toBeNull();
    const invitation = await createPeerInvite(db, { node: "remote", mode: "talk", now: 1000 });
    expect(await consumeInboundPeerInvite(db, invitation.token, "foreign", 1001, "home")).toBeNull();
    expect(await consumeInboundPeerInvite(db, invitation.token, "remote", 1001, "home")).not.toBeNull();
    expect(await consumeInboundPeerInvite(db, invitation.token, "remote", 1002, "home")).toBeNull();
    await setPeerLinkApproval(db, "remote", "pending");
    await db.execute({ sql: "UPDATE gateway_peer_invites SET revoked_at=1003 WHERE invite_id=?", args: [invitation.invite.inviteId] });
    await approveConsumedPeerInviteLinks(db, 1004);
    expect((await getPeerLink(db, "remote"))?.approvalState).toBe("pending");
    await db.execute({ sql: "UPDATE gateway_peer_invites SET revoked_at=NULL WHERE invite_id=?", args: [invitation.invite.inviteId] });
    await db.execute("UPDATE gateway_peer_links SET token_hash='rotated' WHERE node_name='remote'");
    await approveConsumedPeerInviteLinks(db, 1005);
    expect((await getPeerLink(db, "remote"))?.approvalState).toBe("pending");
    expect(await authenticateInboundPeerToken(db, invitation.token, "remote", 1005, "home")).toBeNull();
  });

  it("commits shared-thread identity without grants and still refuses replacement IDs, mode changes and tombstones", async () => {
    const { db } = await fixture();
    const link = await linked(db);
    await db.execute("INSERT INTO threads (thread_id,name,created_at,updated_at) VALUES ('t_local','work',1,1)");
    const input = { node: "remote", threadName: "work", expectedGeneration: link.generation, expectedLocalThreadId: "t_local", remoteThreadId: "t_remote", expectedLinkMode: "talk" as const };
    expect(await commitFencedPeerThreadShare(db, input)).toEqual({ ok: true });
    expect((await getPeerSharedThread(db, "work", "remote"))?.remoteThreadId).toBe("t_remote");
    expect(await listPeerGrants(db)).toEqual([]);
    expect(await commitFencedPeerThreadShare(db, { ...input, expectedLocalThreadId: "replacement" })).toEqual({ ok: false, reason: "thread_identity_mismatch" });
    expect(await commitFencedPeerThreadShare(db, { ...input, remoteThreadId: "replacement" })).toEqual({ ok: false, reason: "share_identity_mismatch" });
    expect(await commitFencedPeerThreadShare(db, { ...input, expectedLinkMode: "owner" })).toEqual({ ok: false, reason: "link_invalidated" });
    await db.execute("UPDATE gateway_peer_shared_threads SET unshared_at=2");
    expect(await commitFencedPeerThreadShare(db, input)).toEqual({ ok: false, reason: "thread_unshared" });
  });

  it("retires public grant mutation APIs and the old notification hook", async () => {
    const { db, manager } = await fixture();
    await linked(db);
    const unsubscribe = manager.onGrantChanged(() => { throw new Error("retired listener must stay inert"); });
    for (const operation of [
      manager.grantPeerAccess("remote", "agent", "a_local", ["dm"]),
      manager.revokePeerAccess("remote", "agent", "a_local"),
      manager.revokeAllPeerAccess("remote"),
      manager.listGrants("remote"),
    ]) await expect(operation).rejects.toMatchObject({ code: "peer_grants_retired", status: 410 });
    unsubscribe();
    expect(await listPeerGrants(db)).toEqual([]);
  });
});

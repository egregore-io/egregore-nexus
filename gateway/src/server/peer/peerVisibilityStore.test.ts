// @vitest-environment node
import { mkdtemp, rm } from "node:fs/promises";
import { applyGatewayDurableTestSchema } from "@server/store/tests/durableTestSchema";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { afterEach, describe, expect, it } from "vitest";

import { createGatewayStore } from "@server/store/client";
import {
  LEGACY_PEER_LINK_RENEWAL_ERROR,
  approveConsumedPeerInviteLinks,
  authenticateInboundPeerToken,
  consumeInboundPeerInvite,
  createPeerInvite,
  expireLegacyPeerLinks,
  getPeerLink,
  getPeerVisibility,
  hashPeerToken,
  insertPeerLink,
  inspectInboundPeerInvite,
  listInboundPeerCandidatePsks,
  listLegacyPeerRejectionPsks,
  listPeerInvites,
  listPeerLinkSecrets,
  markAllPeerLinksDisconnected,
  normalizePeerVisibility,
  renamePeerLink,
  rotateInboundPeerLink,
  setPeerLinkApproval,
  setPeerLinkMetadata,
  setPeerLinkStatus,
  setPeerVisibility,
} from "./store";

const cleanups: Array<() => Promise<void>> = [];
afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

async function fixture() {
  const directory = await mkdtemp(join(tmpdir(), "nexus-peer-policy-store-"));
  const url = pathToFileURL(join(directory, "gateway.sqlite")).href;
  let db = await createGatewayStore({ url });
  await applyGatewayDurableTestSchema(db);
  cleanups.push(async () => {
    db.close();
    await rm(directory, { recursive: true, force: true });
  });
  return {
    get db() { return db; },
    async reopen() {
      db.close();
      db = await createGatewayStore({ url });
      await applyGatewayDurableTestSchema(db);
      return db;
    },
  };
}

const selected = { mode: "selected" as const, agentIds: ["a_zeta", "a_alpha", "a_zeta"] };
const canonicalSelected = { mode: "selected", agentIds: ["a_alpha", "a_zeta"], groups: [] };

describe("durable peer protocol floor and visibility", () => {
  it("never widens missing or renamed-away links to the existing-link default all", async () => {
    const store = await fixture();
    expect(await getPeerVisibility(store.db, "missing")).toEqual({ mode: "none", agentIds: [] });
    await insertPeerLink(store.db, { node: "before", direction: "inbound", token: "nxlink_owned-rename-fixture", now: 1 });
    expect(await getPeerVisibility(store.db, "before")).toEqual({ mode: "all", agentIds: [] });
    await setPeerVisibility(store.db, "before", selected, 2);
    const result = await renamePeerLink(store.db, { fromLabel: "before", toLabel: "after", localNodeName: "local", now: 3 });
    expect(result.ok).toBe(true);
    expect(await getPeerVisibility(store.db, "before")).toEqual({ mode: "none", agentIds: [] });
    expect(await getPeerVisibility(store.db, "after")).toEqual(canonicalSelected);
  });

  it("additively retains old links for renewal and refuses credentials before and after expiry", async () => {
    const store = await fixture();
    // Reproduce an installed database predating both additive policy columns.
    for (const table of ["peer_links", "peer_invites"]) {
      await store.db.execute(`ALTER TABLE ${table} DROP COLUMN protocol_version`);
      await store.db.execute(`ALTER TABLE ${table} DROP COLUMN visibility_json`);
    }
    const token = "nxlink_legacy-store-test-secret";
    const inviteToken = "nxinv_legacy-store-test-secret";
    await store.db.execute({
      sql: `INSERT INTO gateway_peer_links
            (node_name, link_id, direction, mode, approval_state, generation, token_hash,
             status, roster_synced, roster_revision, created_at, updated_at)
            VALUES ('legacy', 'lnk_retained', 'inbound', 'talk', 'pending', 7, ?,
                    'connected', 1, 9, 10, 10)`,
      args: [hashPeerToken(token)],
    });
    await store.db.execute({
      sql: `INSERT INTO gateway_peer_invites
            (invite_id, node_name, mode, token_hash, expires_at, created_at)
            VALUES ('inv_retained', '*', 'talk', ?, 100000, 10)`,
      args: [hashPeerToken(inviteToken)],
    });
    await store.db.execute({
      sql: `INSERT INTO gateway_peer_invites
            (invite_id, node_name, mode, token_hash, expires_at, consumed_at, created_at)
            VALUES ('inv_consumed', 'legacy', 'talk', ?, 100000, 10, 9)`,
      args: [hashPeerToken(token)],
    });
    const db = await store.reopen();
    expect(await getPeerLink(db, "legacy")).toMatchObject({ protocolVersion: 1, generation: 7 });
    expect(await getPeerVisibility(db, "legacy")).toEqual({ mode: "all", agentIds: [] });
    expect(await authenticateInboundPeerToken(db, token, "legacy", 100)).toBeNull();
    expect(await getPeerLink(db, "legacy")).toMatchObject({ approvalState: "pending" });
    expect(await consumeInboundPeerInvite(db, inviteToken, "remote", 100)).toBeNull();
    expect(await inspectInboundPeerInvite(db, inviteToken, 100)).toMatchObject({ status: "refused" });
    expect(await listInboundPeerCandidatePsks(db, 100)).toEqual([]);
    expect(await listPeerLinkSecrets(db)).toEqual([]);

    await expireLegacyPeerLinks(db, 100);
    const expired = await getPeerLink(db, "legacy");
    expect(expired).toMatchObject({
      linkId: "lnk_retained", protocolVersion: 1, generation: 8, status: "error",
      rosterSynced: false, rosterRevision: 0, lastError: LEGACY_PEER_LINK_RENEWAL_ERROR,
    });
    expect(await listPeerInvites(db)).toMatchObject([
      { inviteId: "inv_retained", revokedAt: 100 }, { inviteId: "inv_consumed", revokedAt: 100 },
    ]);
    expect(await setPeerLinkApproval(db, "legacy", "approved", { now: 200 })).toBeUndefined();
    expect(await setPeerLinkMetadata(db, "legacy", { approvalState: "approved", now: 200 })).toBe(false);
    expect(await setPeerLinkStatus(db, "legacy", "connected", { now: 200 })).toBe(false);
    expect(await rotateInboundPeerLink(db, {
      node: "legacy", expectedGeneration: 8, token: "nxlink_new-manual-rotation-secret", now: 200,
    })).toEqual({ ok: false, reason: "needs_renewal" });
    await approveConsumedPeerInviteLinks(db, 200);
    await markAllPeerLinksDisconnected(db, 200);
    await expireLegacyPeerLinks(db, 200);
    expect(await getPeerLink(db, "legacy")).toEqual(expired);
    await store.reopen();
    await expireLegacyPeerLinks(store.db, 300);
    expect(await getPeerLink(store.db, "legacy")).toEqual(expired);
    expect(await authenticateInboundPeerToken(store.db, token, "legacy", 300)).toBeNull();
    expect(await consumeInboundPeerInvite(store.db, inviteToken, "remote", 300)).toBeNull();
    expect(await listPeerInvites(store.db)).toMatchObject([{ revokedAt: 100 }, { revokedAt: 100 }]);
  });

  it("keeps canonical visibility per link across reopening and fails closed for corrupt policy", async () => {
    const store = await fixture();
    const link = await insertPeerLink(store.db, {
      node: "one", direction: "inbound", token: "nxlink_one-current-test-secret", now: 1,
    });
    await insertPeerLink(store.db, {
      node: "two", direction: "outbound", token: "nxlink_two-current-test-secret", now: 1,
    });
    expect(link).toMatchObject({ protocolVersion: 2, visibility: { mode: "all", agentIds: [] } });
    expect(await setPeerVisibility(store.db, "one", selected, 2)).toMatchObject({ visibility: canonicalSelected });
    expect(await getPeerVisibility(store.db, "two")).toEqual({ mode: "all", agentIds: [] });
    await store.reopen();
    expect(await getPeerVisibility(store.db, "one")).toEqual(canonicalSelected);
    expect(await getPeerLink(store.db, "one")).toMatchObject({ linkId: link.linkId, protocolVersion: 2 });
    expect(await setPeerVisibility(store.db, "missing", selected)).toBeNull();
    expect(await getPeerVisibility(store.db, "missing")).toEqual({ mode: "none", agentIds: [] });
    await expect(setPeerVisibility(store.db, "one", { mode: "selected", agentIds: ["bad\nidentity"] })).rejects.toThrow("immutable");
    expect(await getPeerVisibility(store.db, "one")).toEqual(canonicalSelected);
    await store.db.execute("UPDATE gateway_peer_links SET visibility_json = 'broken' WHERE node_name = 'one'");
    expect(await getPeerVisibility(store.db, "one")).toEqual({ mode: "none", agentIds: [] });
    expect(await setPeerVisibility(store.db, "one", { mode: "none", agentIds: [] }, 3)).toMatchObject({
      visibility: { mode: "none", agentIds: [] },
    });
    await expireLegacyPeerLinks(store.db, 4);
    expect(await getPeerLink(store.db, "one")).toMatchObject({ protocolVersion: 2, generation: 1, status: "disconnected" });
  });

  it("transfers the invite's local selection only onto the inviter's durable link", async () => {
    const inviter = await fixture();
    const acceptor = await fixture();
    const input = { mode: "selected" as const, agentIds: [...selected.agentIds], groups: ["team", "team"] };
    const inviteSelection = { ...canonicalSelected, groups: ["team"] };
    const { invite, token } = await createPeerInvite(inviter.db, { visibility: input, now: 10 });
    input.agentIds.splice(0, input.agentIds.length, "a_changed_after_creation");
    expect(invite).toMatchObject({ protocolVersion: 2, visibility: inviteSelection });
    await inviter.reopen();
    const consumed = await consumeInboundPeerInvite(inviter.db, token, "acceptor", 20);
    expect(consumed).toMatchObject({ protocolVersion: 2, visibility: inviteSelection });
    expect(await getPeerVisibility(inviter.db, "acceptor")).toEqual(inviteSelection);
    expect(await consumeInboundPeerInvite(inviter.db, token, "acceptor", 21)).toBeNull();
    const ownLink = await insertPeerLink(acceptor.db, { node: "inviter", direction: "outbound", token, now: 20 });
    expect(ownLink.visibility).toEqual({ mode: "all", agentIds: [] });
    await inviter.reopen();
    expect(await getPeerVisibility(inviter.db, "acceptor")).toEqual(inviteSelection);
    expect(await authenticateInboundPeerToken(inviter.db, token, "acceptor", 30)).toMatchObject({ protocolVersion: 2 });
  });

  it("exposes obsolete link PSKs only through the bounded rejection lookup", async () => {
    const { db } = await fixture();
    const legacyToken = "nxlink_legacy-rejection-only-secret";
    const currentToken = "nxlink_current-authentication-secret";
    await insertPeerLink(db, { node: "current", direction: "inbound", token: currentToken });
    for (const [node, direction, approvalState] of [
      ["legacy", "inbound", "approved"],
      ["duplicate", "inbound", "approved"],
      ["refused", "inbound", "refused"],
      ["outbound", "outbound", "approved"],
    ] as const) {
      await insertPeerLink(db, {
        node, direction, approvalState,
        token: node === "refused" || node === "outbound" ? `nxlink_${node}-excluded-secret` : legacyToken,
      });
    }
    await db.execute("UPDATE gateway_peer_links SET protocol_version = NULL WHERE node_name <> 'current'");
    const { token: inviteToken } = await createPeerInvite(db, { now: 10 });
    await db.execute("UPDATE gateway_peer_invites SET protocol_version = 1");
    expect((await listInboundPeerCandidatePsks(db, 20)).map((psk) => psk.toString("hex")))
      .toEqual([hashPeerToken(currentToken)]);
    const rejectionPsks = await listLegacyPeerRejectionPsks(db);
    expect(rejectionPsks.map((psk) => psk.toString("hex"))).toEqual([hashPeerToken(legacyToken)]);
    expect(rejectionPsks.every((psk) => psk.length === 32)).toBe(true);
    expect(await authenticateInboundPeerToken(db, legacyToken, "legacy", 20)).toBeNull();
    expect(await consumeInboundPeerInvite(db, inviteToken, "remote", 20)).toBeNull();
    await expireLegacyPeerLinks(db, 30);
    expect((await listLegacyPeerRejectionPsks(db)).map((psk) => psk.toString("hex")))
      .toEqual([hashPeerToken(legacyToken)]);
    expect(await authenticateInboundPeerToken(db, legacyToken, "legacy", 40)).toBeNull();
    expect(await consumeInboundPeerInvite(db, inviteToken, "remote", 40)).toBeNull();
  });

  it("fails the legacy rejection lookup closed above 512 matching rows", async () => {
    const { db } = await fixture();
    const hash = hashPeerToken("nxlink_legacy-bounded-lookup-secret");
    const rows = Array.from({ length: 513 }, (_, index) => ({
      sql: `INSERT INTO gateway_peer_links
            (node_name, link_id, direction, token_hash, created_at, updated_at)
            VALUES (?, ?, 'inbound', ?, 1, 1)`,
      args: [`legacy-${index}`, `lnk_legacy-${index}`, hash],
    }));
    await db.batch(rows.slice(0, 512), "write");
    expect((await listLegacyPeerRejectionPsks(db)).map((psk) => psk.toString("hex"))).toEqual([hash]);
    await db.execute(rows[512]!);
    expect(await listLegacyPeerRejectionPsks(db)).toEqual([]);
    expect(await listInboundPeerCandidatePsks(db)).toEqual([]);
  });

  it("bounds immutable selectors and preserves current protocol policy across rekey", async () => {
    expect(normalizePeerVisibility(selected)).toEqual(canonicalSelected);
    expect(() => normalizePeerVisibility({ mode: "selected", agentIds: Array(513).fill("a_same") })).toThrow("512");
    for (const id of ["", " ", "a_bad\nidentity", "a_" + "x".repeat(256)]) {
      expect(() => normalizePeerVisibility({ mode: "selected", agentIds: [id] })).toThrow("immutable");
    }
    expect(normalizePeerVisibility({ mode: "selected", agentIds: ["opaque-stable-id"], groups: ["team", "admin", "team"] }))
      .toEqual({ mode: "selected", agentIds: ["opaque-stable-id"], groups: ["admin", "team"] });
    expect(() => normalizePeerVisibility({ mode: "selected", agentIds: ["a_one"], groups: Array(512).fill("team") })).toThrow("512");
    const { db } = await fixture();
    const firstToken = "nxlink_before-current-rotation-secret";
    const nextToken = "nxlink_after-current-rotation-secret";
    await insertPeerLink(db, { node: "current", direction: "inbound", token: firstToken, visibility: selected });
    const rotated = await rotateInboundPeerLink(db, { node: "current", expectedGeneration: 1, token: nextToken });
    expect(rotated).toMatchObject({ ok: true, link: { protocolVersion: 2, generation: 2, visibility: canonicalSelected } });
    expect(await authenticateInboundPeerToken(db, firstToken, "current")).toBeNull();
    expect(await authenticateInboundPeerToken(db, nextToken, "current")).toMatchObject({ protocolVersion: 2 });
  });
});

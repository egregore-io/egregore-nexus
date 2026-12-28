// @vitest-environment node
import { randomUUID } from "node:crypto";
import { DatabaseSync } from "node:sqlite";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { Client } from "@libsql/client";
import { afterEach, describe, expect, it, vi } from "vitest";
import WebSocket, { WebSocketServer } from "ws";

import { GATEWAY_DURABLE_SCHEMA_STATEMENTS } from "@server/store/durableSchema";
import { GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS } from "@server/store/durableExtendedSchema";
import type {
  GatewayPluginDbClient,
  PluginBatchResult,
  PluginQueryResult,
  PluginSqlParam,
  PluginSqlStatement,
} from "@server/store/pluginDbClient";
import { createPluginDbClientAdapter } from "@server/store/pluginDbClientAdapter";
import { PeerLinkManager } from "./manager";
import { loadOrCreateNodeSigningIdentity } from "./nodeIdentity";
import { LINK_PROTOCOL_VERSION, PEER_WS_PATH } from "./protocol";
import {
  consumeInboundPeerInvite,
  createPeerInvite,
  deletePeerLink,
  getPeerLink,
  insertPeerLink,
  listProjectedRemoteAgents,
  pinPeerRemoteNodeId,
  replacePeerRemoteAgents,
  rotateInboundPeerLink,
  setPeerVisibility,
  updatePeerVisibility,
} from "./store";

const cleanups: Array<() => Promise<void> | void> = [];

afterEach(async () => {
  vi.restoreAllMocks();
  for (const fn of cleanups.splice(0).reverse()) {
    await fn();
  }
});

function toSqliteBindings(params?: readonly PluginSqlParam[]): Array<string | number | null | Uint8Array> {
  return (params ?? []).map((value) => {
    if (typeof value === "boolean") return value ? 1 : 0;
    return value;
  });
}

function createSqliteBackedPluginDb(
  sqlite: DatabaseSync,
  hooks: {
    beforeBatch?: () => Promise<void>;
    beforeExecute?: () => Promise<void>;
  } = {},
): GatewayPluginDbClient {
  const client = {
    async query(sql: string, params?: readonly PluginSqlParam[]): Promise<PluginQueryResult> {
      const stmt = sqlite.prepare(sql);
      const rawRows = stmt.all(...toSqliteBindings(params)) as Array<Record<string, unknown>>;
      const columns = rawRows.length > 0 ? Object.keys(rawRows[0]!) : [];
      const rows = rawRows.map((row) => columns.map((col) => row[col]));
      return { columns, rows, truncated: false };
    },
    async execute(sql: string, params?: readonly PluginSqlParam[]): Promise<PluginBatchResult> {
      if (hooks.beforeExecute) {
        await hooks.beforeExecute();
      }
      const res = sqlite.prepare(sql).run(...toSqliteBindings(params));
      const changes = Number(res.changes ?? 0);
      return { totalChanges: changes, statementChanges: [changes], elapsedMs: 1 };
    },
    async batch(statements: readonly PluginSqlStatement[]): Promise<PluginBatchResult> {
      if (hooks.beforeBatch) {
        await hooks.beforeBatch();
      }
      sqlite.exec("BEGIN IMMEDIATE");
      try {
        const statementChanges: number[] = [];
        let totalChanges = 0;
        for (const item of statements) {
          const res = sqlite.prepare(item.sql).run(...toSqliteBindings(item.params));
          const changes = Number(res.changes ?? 0);
          statementChanges.push(changes);
          totalChanges += changes;
        }
        sqlite.exec("COMMIT");
        return { totalChanges, statementChanges, elapsedMs: 1 };
      } catch (error) {
        sqlite.exec("ROLLBACK");
        throw error;
      }
    },
  };
  return client as unknown as GatewayPluginDbClient;
}

function createAdapterStore(hooks: { beforeBatch?: () => Promise<void>; beforeExecute?: () => Promise<void> } = {}) {
  const sqlite = new DatabaseSync(":memory:");
  for (const sql of GATEWAY_DURABLE_SCHEMA_STATEMENTS) {
    sqlite.exec(sql);
  }
  for (const sql of GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS) {
    sqlite.exec(sql);
  }
  const db = createPluginDbClientAdapter(createSqliteBackedPluginDb(sqlite, hooks));
  cleanups.push(() => {
    db.close();
    sqlite.close();
  });
  return { sqlite, db };
}

async function waitFor(predicate: () => boolean | Promise<boolean>, timeoutMs = 4_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  throw new Error(`waitFor timed out after ${timeoutMs}ms`);
}

describe("peer link store operations over PluginDbClientAdapter", () => {
  it("consumes an invite, syncs remote agents, updates visibility, rotates, and pins node ID without interleaved reads", async () => {
    const { db } = createAdapterStore();
    const now = 1_700_000_000_000;
    const remoteNodeId = randomUUID();

    const { invite, token } = await createPeerInvite(db, {
      node: "*",
      mode: "talk",
      visibility: { mode: "selected", agentIds: ["a_planner"] },
      now,
    });
    expect(invite.inviteId).toBeTruthy();

    const consumed = await consumeInboundPeerInvite(db, token, "studio-west", now + 100, "studio-east", {
      claimedNodeId: remoteNodeId,
      localNodeId: randomUUID(),
    });
    expect(consumed).toBeTruthy();
    expect(consumed?.node).toBe("studio-west");
    expect(consumed?.visibility).toEqual({ mode: "selected", agentIds: ["a_planner"], groups: [] });

    const syncedFirst = await replacePeerRemoteAgents(
      db,
      "studio-west",
      [
        {
          agentId: "a_remote_alpha",
          name: "alpha",
          harness: "claude",
          mode: "headless",
          presence: "online",
          active: true,
          startedAt: now,
          updatedAt: now + 100,
        },
        {
          agentId: "a_remote_beta",
          name: "beta",
          harness: "claude",
          mode: "headless",
          presence: "online",
          active: true,
          startedAt: now,
          updatedAt: now + 100,
        },
      ],
      { expectedGeneration: 1, revision: 1, now: now + 200 },
    );
    expect(syncedFirst).toBe(true);
    expect((await listProjectedRemoteAgents(db, { node: "studio-west" })).map((a) => a.agentId)).toEqual([
      "a_remote_alpha",
      "a_remote_beta",
    ]);

    // Replacing with a smaller set removes vanished agents without read-after-write inside tx.
    const syncedSecond = await replacePeerRemoteAgents(
      db,
      "studio-west",
      [
        {
          agentId: "a_remote_beta",
          name: "beta",
          harness: "claude",
          mode: "headless",
          presence: "online",
          active: true,
          startedAt: now,
          updatedAt: now + 300,
        },
      ],
      { expectedGeneration: 1, revision: 2, now: now + 300 },
    );
    expect(syncedSecond).toBe(true);
    expect((await listProjectedRemoteAgents(db, { node: "studio-west" })).map((a) => a.agentId)).toEqual([
      "a_remote_beta",
    ]);

    const visSet = await setPeerVisibility(db, "studio-west", { mode: "all", agentIds: [] }, now + 400);
    expect(visSet?.visibility).toEqual({ mode: "all", agentIds: [] });
    expect(await setPeerVisibility(db, "missing-node", { mode: "none", agentIds: [] }, now + 400)).toBeNull();

    const visUpdated = await updatePeerVisibility(
      db,
      "studio-west",
      (current) => ({
        changed: current.mode !== "none",
        next: { mode: "none", agentIds: [] },
      }),
      now + 500,
    );
    expect(visUpdated?.result.changed).toBe(true);
    expect(visUpdated?.link.visibility).toEqual({ mode: "none", agentIds: [] });

    const rotated = await rotateInboundPeerLink(db, {
      node: "studio-west",
      expectedGeneration: 1,
      token: "nxlink_rotated_token_value_1234567890",
      now: now + 600,
    });
    expect(rotated.ok).toBe(true);
    if (rotated.ok) {
      expect(rotated.link.generation).toBe(2);
    }
    const staleRotate = await rotateInboundPeerLink(db, {
      node: "studio-west",
      expectedGeneration: 1,
      token: "nxlink_stale_token_value_1234567890",
      now: now + 700,
    });
    expect(staleRotate).toEqual({ ok: false, reason: "generation_mismatch", currentGeneration: 2 });

    // Pin remote node ID on a fresh link without an existing pinned ID.
    await insertPeerLink(db, {
      node: "studio-north",
      direction: "inbound",
      mode: "talk",
      token: "nxlink_north_initial_token_1234567890",
      now: now + 800,
    });
    const northUuid = randomUUID();
    expect(
      await pinPeerRemoteNodeId(db, {
        node: "studio-north",
        remoteNodeId: northUuid,
        expectedGeneration: 1,
        now: now + 850,
      }),
    ).toBe(true);
    expect(
      await pinPeerRemoteNodeId(db, {
        node: "studio-north",
        remoteNodeId: northUuid,
        expectedGeneration: 1,
        now: now + 860,
      }),
    ).toBe(true);
    await expect(
      pinPeerRemoteNodeId(db, {
        node: "studio-north",
        remoteNodeId: randomUUID(),
        expectedGeneration: 1,
        now: now + 870,
      }),
    ).rejects.toThrow();
  });

  it("enforces single-use invite atomically in SQL when two computers redeem the same invite concurrently", async () => {
    const { sqlite } = createAdapterStore();
    const now = 1_700_000_000_000;
    const setupDb = createPluginDbClientAdapter(createSqliteBackedPluginDb(sqlite));
    cleanups.push(() => setupDb.close());

    const { token } = await createPeerInvite(setupDb, {
      node: "*",
      mode: "talk",
      now,
    });

    // Synchronize two independent adapter instances right before tx.commit() -> batch() so BOTH
    // have already passed every pre-write SELECT check before either batch runs on SQLite.
    let arrived = 0;
    let releaseBarrier!: () => void;
    const barrier = new Promise<void>((resolve) => {
      releaseBarrier = resolve;
    });
    const waitAtCommitBarrier = async () => {
      arrived += 1;
      if (arrived === 2) releaseBarrier();
      await barrier;
    };

    const dbA = createPluginDbClientAdapter(
      createSqliteBackedPluginDb(sqlite, { beforeBatch: waitAtCommitBarrier }),
    );
    const dbB = createPluginDbClientAdapter(
      createSqliteBackedPluginDb(sqlite, { beforeBatch: waitAtCommitBarrier }),
    );
    cleanups.push(() => {
      dbA.close();
      dbB.close();
    });

    const localId = randomUUID();
    const [resA, resB] = await Promise.all([
      consumeInboundPeerInvite(dbA, token, "workstation-alpha", now + 50, "host-box", {
        claimedNodeId: randomUUID(),
        localNodeId: localId,
      }),
      consumeInboundPeerInvite(dbB, token, "workstation-beta", now + 50, "host-box", {
        claimedNodeId: randomUUID(),
        localNodeId: localId,
      }),
    ]);

    const winners = [resA, resB].filter((item) => item !== null);
    const losers = [resA, resB].filter((item) => item === null);
    expect(winners).toHaveLength(1);
    expect(losers).toHaveLength(1);

    const links = await setupDb.execute("SELECT node_name FROM gateway_peer_links");
    expect(links.rows).toHaveLength(1);
    expect(String(links.rows[0]?.node_name)).toBe(winners[0]?.node);
  });

  it("refuses a late concurrent invite redemption even if the winner's link was already deleted with identical node and timestamp", async () => {
    const { sqlite } = createAdapterStore();
    const now = 1_700_000_000_000;
    const setupDb = createPluginDbClientAdapter(createSqliteBackedPluginDb(sqlite));
    cleanups.push(() => setupDb.close());

    const { token } = await createPeerInvite(setupDb, {
      node: "workstation-same",
      mode: "talk",
      now,
    });

    let releaseLateBatch!: () => void;
    let lateEnteredBatch!: () => void;
    const lateAtBatch = new Promise<void>((resolve) => {
      lateEnteredBatch = resolve;
    });
    const allowLateBatch = new Promise<void>((resolve) => {
      releaseLateBatch = resolve;
    });

    const lateDb = createPluginDbClientAdapter(
      createSqliteBackedPluginDb(sqlite, {
        beforeBatch: async () => {
          lateEnteredBatch();
          await allowLateBatch;
        },
      }),
    );
    cleanups.push(() => lateDb.close());

    const localId = randomUUID();
    const latePromise = consumeInboundPeerInvite(lateDb, token, "workstation-same", now + 50, "host-box", {
      claimedNodeId: randomUUID(),
      localNodeId: localId,
    });
    await lateAtBatch;

    // Winner consumes the invite with the exact same node name and timestamp, then removes the link.
    const winner = await consumeInboundPeerInvite(setupDb, token, "workstation-same", now + 50, "host-box", {
      claimedNodeId: randomUUID(),
      localNodeId: localId,
    });
    expect(winner?.node).toBe("workstation-same");
    expect(await deletePeerLink(setupDb, "workstation-same")).toBe(true);

    // Late racer finally executes its batch: UPDATE affects 0 rows -> changes() = 0 -> INSERT writes 0 rows.
    releaseLateBatch();
    expect(await latePromise).toBeNull();
    expect(await getPeerLink(setupDb, "workstation-same")).toBeUndefined();
  });

  it("logs inbound peer rejections without leaking tokens and persists plain lastError on unexpected closes (1011, 4401)", async () => {
    const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => undefined);

    const hostHome = await mkdtemp(join(tmpdir(), "nexus-peer-diag-host-"));
    const peerHome = await mkdtemp(join(tmpdir(), "nexus-peer-diag-peer-"));
    cleanups.push(async () => {
      await rm(hostHome, { recursive: true, force: true });
      await rm(peerHome, { recursive: true, force: true });
    });

    const { db: hostDb } = createAdapterStore();
    const { db: peerDb } = createAdapterStore();

    const hostSigning = loadOrCreateNodeSigningIdentity({
      nexusHome: hostHome,
      readMachineId: () => `diag-host-${hostHome}`,
    });
    const peerSigning = loadOrCreateNodeSigningIdentity({
      nexusHome: peerHome,
      readMachineId: () => `diag-peer-${peerHome}`,
    });

    const hostManager = new PeerLinkManager({
      db: () => hostDb,
      nexusHome: hostHome,
      localNodeName: "diag-host",
      localNodeId: hostSigning.nodeId,
      nodeSigningIdentity: () => hostSigning,
      allowTalkMode: true,
    });
    await hostManager.start();
    cleanups.push(() => hostManager.stop());

    // 1. Verify inviting side logs why an unknown/used token was refused without logging the secret token.
    const secretToken = "nxinv_super_secret_token_never_log_me_987654321";
    const verifyFn = (
      hostManager as unknown as {
        verifyInboundPeerAuth: (
          token: string,
          claimedNode?: string,
          claimedNodeId?: string,
          transport?: "direct" | "relay",
        ) => Promise<{ ok: boolean; wsCloseCode?: number }>;
      }
    ).verifyInboundPeerAuth.bind(hostManager);

    const authRejected = await verifyFn(secretToken, "diag-peer", peerSigning.nodeId, "relay");
    expect(authRejected.ok).toBe(false);
    expect(authRejected.wsCloseCode).toBe(4401);

    const loggedText = warnSpy.mock.calls.map((args) => args.map(String).join(" ")).join("\n");
    expect(loggedText).toContain("inbound peer rejected");
    expect(loggedText).toContain("invalid_or_used_token");
    expect(loggedText).not.toContain(secretToken);

    // 2. Verify joining side records a plain lastError when the remote closes with 1011 or 4401.
    let closeCodeToSend = 1011;
    let closeReasonToSend = "auth store unavailable";
    const wss = new WebSocketServer({ host: "127.0.0.1", port: 0, path: PEER_WS_PATH });
    await new Promise<void>((resolve) => wss.once("listening", resolve));
    const port = (wss.address() as { port: number }).port;
    wss.on("connection", (ws: WebSocket) => {
      setTimeout(() => {
        ws.close(closeCodeToSend, closeReasonToSend);
      }, 20);
    });
    cleanups.push(
      () =>
        new Promise<void>((resolve) => {
          wss.close(() => resolve());
        }),
    );

    const peerManager = new PeerLinkManager({
      db: () => peerDb,
      nexusHome: peerHome,
      localNodeName: "diag-peer",
      localNodeId: peerSigning.nodeId,
      nodeSigningIdentity: () => peerSigning,
      allowTalkMode: true,
      reconnectInitialMs: 5_000,
      reconnectMaxMs: 5_000,
    });
    await peerManager.start();
    cleanups.push(() => peerManager.stop());

    await peerManager.addOutboundLink(
      "diag-host",
      `http://127.0.0.1:${port}`,
      "nxlink_joining_secret_token_1234567890",
      "talk",
    );

    await waitFor(async () => {
      const link = await getPeerLink(peerDb, "diag-host");
      return Boolean(link?.lastError?.includes("1011"));
    });
    const after1011 = await getPeerLink(peerDb, "diag-host");
    expect(after1011?.lastError).toContain("auth store unavailable");
    expect(after1011?.lastError).toContain("1011");

    // Re-test unexpected close 4401 with empty close reason.
    await peerManager.removeLink("diag-host");
    closeCodeToSend = 4401;
    closeReasonToSend = "";
    await peerManager.addOutboundLink(
      "diag-host-second",
      `http://127.0.0.1:${port}`,
      "nxlink_joining_secret_token_0987654321",
      "talk",
    );

    await waitFor(async () => {
      const link = await getPeerLink(peerDb, "diag-host-second");
      return Boolean(link?.lastError?.includes("4401"));
    });
    const after4401 = await getPeerLink(peerDb, "diag-host-second");
    expect(after4401?.lastError).toContain("4401");
  });

  it("preserves both simultaneous visibility removals via CAS retry over PluginDbClientAdapter", async () => {
    let barrierArmed = false;
    let arrived = 0;
    let releaseBarrier!: () => void;
    const barrier = new Promise<void>((resolve) => {
      releaseBarrier = resolve;
    });

    const { db } = createAdapterStore({
      beforeExecute: async () => {
        if (!barrierArmed) return;
        arrived += 1;
        if (arrived === 2) {
          barrierArmed = false;
          releaseBarrier();
        } else {
          await barrier;
        }
      },
    });

    await insertPeerLink(db, {
      node: "cas-peer",
      direction: "inbound",
      mode: "talk",
      token: "nxlink_cas_vis_token_1234567890",
      visibility: { mode: "selected", agentIds: ["a_1", "a_2"] },
      now: 1_000,
    });

    barrierArmed = true;
    const [r1, r2] = await Promise.all([
      updatePeerVisibility(
        db,
        "cas-peer",
        (cur) => ({ next: { mode: "selected", agentIds: cur.agentIds.filter((id) => id !== "a_1") } }),
        2_000,
      ),
      updatePeerVisibility(
        db,
        "cas-peer",
        (cur) => ({ next: { mode: "selected", agentIds: cur.agentIds.filter((id) => id !== "a_2") } }),
        2_001,
      ),
    ]);
    expect(r1).not.toBeNull();
    expect(r2).not.toBeNull();
    const finalLink = await getPeerLink(db, "cas-peer");
    expect(finalLink?.visibility).toEqual({ mode: "selected", agentIds: [], groups: [] });
  });

  it("rejects stale concurrent roster update after a newer revision without retaining stale agents or regressing revision", async () => {
    let barrierArmed = false;
    let releaseStaleBatch!: () => void;
    const staleBatchGate = new Promise<void>((resolve) => {
      releaseStaleBatch = resolve;
    });
    let batchCount = 0;

    const { db } = createAdapterStore({
      beforeBatch: async () => {
        if (!barrierArmed) return;
        batchCount += 1;
        if (batchCount === 1) {
          // First batch (stale revision) yields so the newer revision commits first.
          await staleBatchGate;
        }
      },
    });

    await insertPeerLink(db, {
      node: "roster-peer",
      direction: "inbound",
      mode: "talk",
      token: "nxlink_roster_race_token_1234567890",
      now: 1_000,
    });

    barrierArmed = true;
    const staleBatchPromise = replacePeerRemoteAgents(
      db,
      "roster-peer",
      [
        {
          agentId: "a_stale",
          name: "stale-agent",
          harness: "codex",
          mode: "headless",
          presence: "online",
          active: true,
          startedAt: 2_000,
          updatedAt: 2_000,
        },
      ],
      { expectedGeneration: 1, revision: 2, now: 2_000 },
    );

    // Wait until the stale update has finished its initial SELECT and reached beforeBatch.
    await waitFor(() => batchCount === 1);

    const newerBatchWon = await replacePeerRemoteAgents(
      db,
      "roster-peer",
      [
        {
          agentId: "a_newer",
          name: "newer-agent",
          harness: "codex",
          mode: "headless",
          presence: "online",
          active: true,
          startedAt: 3_000,
          updatedAt: 3_000,
        },
      ],
      { expectedGeneration: 1, revision: 3, now: 3_000 },
    );
    expect(newerBatchWon).toBe(true);

    // Now let the stale revision execute its buffered batch against the already-committed newer state.
    barrierArmed = false;
    releaseStaleBatch();
    const staleBatchWon = await staleBatchPromise;
    expect(staleBatchWon).toBe(false);

    const linkAfter = await getPeerLink(db, "roster-peer");
    expect(linkAfter?.rosterSynced).toBe(true);
    expect(linkAfter?.rosterRevision).toBe(3);

    const projected = await listProjectedRemoteAgents(db, { node: "roster-peer" });
    expect(projected.map((a) => a.agentId)).toEqual(["a_newer"]);
  });
});

// Keep LINK_PROTOCOL_VERSION referenced for typecheck parity.
void LINK_PROTOCOL_VERSION;

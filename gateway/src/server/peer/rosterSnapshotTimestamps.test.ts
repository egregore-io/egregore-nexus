// @vitest-environment node
import { createServer, type Server } from "node:http";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import type { AddressInfo } from "node:net";
import { afterEach, describe, expect, it, vi } from "vitest";

import { applyGatewayDurableTestSchema } from "@server/store/tests/durableTestSchema";
import { createGatewayStore } from "@server/store/client";
import { GatewayChangeBus } from "@server/store/changeBus";
import { collectClosedSqliteHandles } from "../../../test-fixtures/closedSqliteHandles";
import {
  PeerLinkManager,
  collectLocalAgentSnapshots,
  parsePeerSnapshotTimestampMs,
  validateOutgoingPeerAgentSnapshots,
} from "./manager";
import {
  PEER_WS_PATH,
  parsePeerFrame,
  peerAgentSnapshotSchema,
  type PeerAgentSnapshot,
} from "./protocol";
import { getPeerLink, listProjectedRemoteAgents } from "./store";

const ISO_UPDATED_AT = "2026-12-21T06:02:30Z";
const EXPECTED_ISO_EPOCH_MS = Date.parse(ISO_UPDATED_AT);

async function createSharedViewMemoryDb() {
  const db = await createGatewayStore({ url: ":memory:" });
  await applyGatewayDurableTestSchema(db);
  return db;
}

async function waitFor(predicate: () => boolean | Promise<boolean>, timeoutMs = 5000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  throw new Error("timed out waiting for condition");
}

describe("peer roster.snapshot timestamp normalization and outgoing validation", () => {
  const cleanups: Array<() => Promise<void>> = [];

  afterEach(async () => {
    while (cleanups.length > 0) {
      await cleanups.pop()!();
    }
  });

  it("parses numeric epochs, numeric strings, ISO-8601, and SQLite UTC timestamps and rejects invalid inputs", () => {
    expect(parsePeerSnapshotTimestampMs(1797832950000)).toBe(1797832950000);
    expect(parsePeerSnapshotTimestampMs(1797832950000.9)).toBe(1797832950000);
    expect(parsePeerSnapshotTimestampMs(0)).toBe(0);
    expect(parsePeerSnapshotTimestampMs(BigInt(1797832950000))).toBe(1797832950000);
    expect(parsePeerSnapshotTimestampMs("1797832950000")).toBe(1797832950000);
    expect(parsePeerSnapshotTimestampMs("0")).toBe(0);
    expect(parsePeerSnapshotTimestampMs(ISO_UPDATED_AT)).toBe(EXPECTED_ISO_EPOCH_MS);
    expect(parsePeerSnapshotTimestampMs("2026-12-21T14:02:30.250+08:00")).toBe(EXPECTED_ISO_EPOCH_MS + 250);
    expect(parsePeerSnapshotTimestampMs("2026-12-21 06:02:30")).toBe(EXPECTED_ISO_EPOCH_MS);

    expect(parsePeerSnapshotTimestampMs(null)).toBeUndefined();
    expect(parsePeerSnapshotTimestampMs(undefined)).toBeUndefined();
    expect(parsePeerSnapshotTimestampMs("")).toBeUndefined();
    expect(parsePeerSnapshotTimestampMs("   ")).toBeUndefined();
    expect(parsePeerSnapshotTimestampMs("not-a-timestamp")).toBeUndefined();
    expect(parsePeerSnapshotTimestampMs(Number.NaN)).toBeUndefined();
    expect(parsePeerSnapshotTimestampMs(Number.POSITIVE_INFINITY)).toBeUndefined();
    expect(parsePeerSnapshotTimestampMs(-100)).toBeUndefined();
    expect(parsePeerSnapshotTimestampMs("-100")).toBeUndefined();
  });

  it("exports 14 runtime-less ISO-8601 identities and missing/corrupt timestamps as valid finite numbers", async () => {
    const db = await createSharedViewMemoryDb();
    cleanups.push(async () => {
      db.close();
    });

    // 14 runtime-less identities with ISO-8601 `updated_at` (mirrors live nexus.db).
    for (let i = 1; i <= 14; i += 1) {
      const agentId = `agt_headless_${String(i).padStart(2, "0")}`;
      await db.execute({
        sql: `INSERT INTO identities_directory_v1 (agent_id, name, tier, status, active_session_id, updated_at)
              VALUES (?, ?, 'agent', 'active', NULL, ?)`,
        args: [agentId, `agent-${i}`, ISO_UPDATED_AT],
      });
      // Half have a zero `identities_metadata_v1.updated_at` row; half have no metadata row at all.
      if (i % 2 === 0) {
        await db.execute({
          sql: `INSERT INTO identities_metadata_v1 (agent_id, metadata_json, revision, updated_at)
                VALUES (?, ?, 1, 0)`,
          args: [agentId, JSON.stringify({ kind: "local.agent", defaultHarness: "claude" })],
        });
      }
    }

    // Runtime-less identity with NULL timestamp and one with corrupt text timestamp.
    await db.execute({
      sql: `INSERT INTO identities_directory_v1 (agent_id, name, tier, status, active_session_id, updated_at)
            VALUES ('agt_null_ts', 'null-ts', 'agent', 'active', NULL, NULL),
                   ('agt_bad_ts', 'bad-ts', 'agent', 'active', NULL, 'not-a-date')`,
    });

    // Runtime-backed identity where runtime.updated_at is NULL but runtime.started_at is valid.
    await db.execute({
      sql: `INSERT INTO identities_directory_v1 (agent_id, name, tier, status, active_session_id, updated_at)
            VALUES ('agt_rt_started_only', 'rt-started', 'agent', 'active', 's_rt_1', 'not-a-date')`,
    });
    await db.execute({
      sql: `INSERT INTO core_shared_runtime_status_v1
            (runtime_id, session_id, agent_id, harness, mode, backend, status, started_at, updated_at)
            VALUES ('s_rt_1', 's_rt_1', 'agt_rt_started_only', 'codex', 'headless', 'native', 'online', 1797830000000, NULL)`,
    });

    const snapshots = await collectLocalAgentSnapshots(db);
    expect(snapshots).toHaveLength(17);

    for (let i = 1; i <= 14; i += 1) {
      const agentId = `agt_headless_${String(i).padStart(2, "0")}`;
      const snap = snapshots.find((a) => a.agentId === agentId);
      expect(snap).toBeDefined();
      expect(snap!.updatedAt).toBe(EXPECTED_ISO_EPOCH_MS);
      expect(snap!.startedAt).toBe(EXPECTED_ISO_EPOCH_MS);
      expect(Number.isFinite(snap!.updatedAt)).toBe(true);
      expect(Number.isFinite(snap!.startedAt)).toBe(true);
      expect(peerAgentSnapshotSchema.safeParse(snap).success).toBe(true);
    }

    const nullTs = snapshots.find((a) => a.agentId === "agt_null_ts")!;
    expect(nullTs.updatedAt).toBe(0);
    expect(nullTs.startedAt).toBe(0);

    const badTs = snapshots.find((a) => a.agentId === "agt_bad_ts")!;
    expect(badTs.updatedAt).toBe(0);
    expect(badTs.startedAt).toBe(0);

    const rtStarted = snapshots.find((a) => a.agentId === "agt_rt_started_only")!;
    expect(rtStarted.startedAt).toBe(1797830000000);
    expect(rtStarted.updatedAt).toBe(1797830000000);
    expect(rtStarted.lastHeartbeat).toBe(1797830000000);

    // Wire round-trip must parse cleanly through `parsePeerFrame` (no 1008 rejection).
    const wire = JSON.stringify({
      t: "roster.snapshot",
      node: "workstation-a",
      revision: 1,
      agents: snapshots,
    });
    const parsed = parsePeerFrame(wire);
    expect(parsed).not.toBeNull();
    expect(parsed?.t).toBe("roster.snapshot");
    if (parsed?.t === "roster.snapshot") {
      expect(parsed.agents).toHaveLength(17);
    }
  });

  it("drops schema-invalid outgoing snapshots instead of poisoning roster.snapshot", async () => {
    const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => undefined);
    cleanups.push(async () => {
      warnSpy.mockRestore();
    });

    const db = await createSharedViewMemoryDb();
    cleanups.push(async () => {
      db.close();
    });

    await db.execute({
      sql: `INSERT INTO identities_directory_v1 (agent_id, name, tier, status, active_session_id, updated_at)
            VALUES ('agt_good', 'good-agent', 'agent', 'active', NULL, ?),
                   ('agt_oversized_name', ?, 'agent', 'active', NULL, ?)`,
      args: [ISO_UPDATED_AT, "x".repeat(200), ISO_UPDATED_AT],
    });

    const snapshots = await collectLocalAgentSnapshots(db);
    expect(snapshots.map((a) => a.agentId)).toEqual(["agt_good"]);
    expect(warnSpy).toHaveBeenCalledWith(expect.stringContaining("agt_oversized_name"));

    // Direct guard against injected non-finite snapshots before sending.
    const injectedBad: PeerAgentSnapshot = {
      agentId: "agt_nan",
      name: "nan-agent",
      harness: "claude",
      mode: "headless",
      presence: "offline",
      active: false,
      startedAt: Number.NaN,
      updatedAt: Number.NaN,
    };
    const filtered = validateOutgoingPeerAgentSnapshots([snapshots[0]!, injectedBad], "agent-box");
    expect(filtered.map((a) => a.agentId)).toEqual(["agt_good"]);
    const parsed = parsePeerFrame(
      JSON.stringify({ t: "roster.snapshot", node: "workstation-a", revision: 2, agents: filtered }),
    );
    expect(parsed?.t).toBe("roster.snapshot");
  });

  it("keeps a live peer WebSocket link connected and syncs all 14 runtime-less ISO identities", async () => {
    const dirA = await mkdtemp(join(tmpdir(), "nexus-peer-ts-a-"));
    const dirB = await mkdtemp(join(tmpdir(), "nexus-peer-ts-b-"));
    const dbA = await createGatewayStore({ url: pathToFileURL(join(dirA, "gw.sqlite")).href });
    const dbB = await createGatewayStore({ url: pathToFileURL(join(dirB, "gw.sqlite")).href });
    await applyGatewayDurableTestSchema(dbA);
    await applyGatewayDurableTestSchema(dbB);

    for (let i = 1; i <= 14; i += 1) {
      await dbA.execute({
        sql: `INSERT INTO identities_directory_v1 (agent_id, name, tier, status, active_session_id, updated_at)
              VALUES (?, ?, 'agent', 'active', NULL, ?)`,
        args: [`agt_iso_${String(i).padStart(2, "0")}`, `iso-agent-${i}`, ISO_UPDATED_AT],
      });
    }

    const busA = new GatewayChangeBus();
    const busB = new GatewayChangeBus();
    const managerA = new PeerLinkManager({
      db: () => dbA,
      localNodeName: "workstation-a",
      machineIdReader: () => "machine-workstation-a",
      localOwnerName: () => "operator",
      allowTalkMode: true,
      nexusHome: dirA,
      changeBus: busA,
      reconnectInitialMs: 50,
      reconnectMaxMs: 120,
      rosterDebounceMs: 10,
      pingIntervalMs: 5000,
    });
    const managerB = new PeerLinkManager({
      db: () => dbB,
      localNodeName: "agent-box",
      machineIdReader: () => "machine-agent-box",
      localOwnerName: () => "operator",
      allowTalkMode: true,
      nexusHome: dirB,
      changeBus: busB,
      reconnectInitialMs: 50,
      reconnectMaxMs: 120,
      rosterDebounceMs: 10,
      pingIntervalMs: 5000,
    });

    const serverA: Server = createServer((_req, res) => {
      res.statusCode = 404;
      res.end();
    });
    serverA.on("upgrade", (req, socket, head) => {
      if (new URL(req.url ?? "/", "http://127.0.0.1").pathname === PEER_WS_PATH) {
        void managerA.handleUpgrade(req, socket, head);
      } else {
        socket.destroy();
      }
    });

    cleanups.push(async () => {
      await managerB.stop();
      await managerA.stop();
      await new Promise<void>((resolve) => serverA.close(() => resolve()));
      dbA.close();
      dbB.close();
      await collectClosedSqliteHandles();
      await rm(dirA, { recursive: true, force: true });
      await rm(dirB, { recursive: true, force: true });
    });

    await managerA.start();
    await managerB.start();
    await new Promise<void>((resolve) => serverA.listen(0, "127.0.0.1", resolve));
    const urlA = `http://127.0.0.1:${(serverA.address() as AddressInfo).port}`;

    const invite = await managerA.createInvite({
      node: "agent-box",
      mode: "owner",
      publicUrl: urlA,
    });
    expect(invite.inviteCode).toBeTruthy();
    await managerB.acceptInvite({ inviteCode: invite.inviteCode! });

    await waitFor(async () => {
      const linkOnB = await getPeerLink(dbB, "workstation-a");
      const projected = await listProjectedRemoteAgents(dbB, { node: "workstation-a" });
      return linkOnB?.status === "connected" && linkOnB.rosterSynced && projected.length === 14;
    });

    const projected = await listProjectedRemoteAgents(dbB, { node: "workstation-a" });
    expect(projected).toHaveLength(14);
    for (const agent of projected) {
      expect(agent.updatedAt).toBe(EXPECTED_ISO_EPOCH_MS);
      expect(agent.startedAt).toBe(EXPECTED_ISO_EPOCH_MS);
    }
    const linkOnA = await getPeerLink(dbA, "agent-box");
    expect(linkOnA?.status).toBe("connected");
    expect(linkOnA?.lastError).toBeUndefined();
  });
});

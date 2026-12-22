import { linkSync, mkdirSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";

import { createClient, type Client } from "@libsql/client";
import { afterEach, describe, expect, it, vi } from "vitest";

import { ProcessingService } from "../hooks/processingService";
import { createGatewayHookService } from "../hooks/service";
import { applyCanonicalProjection, type CanonicalProjectionEvent } from "../projection/apply";
import {
  GatewayProjectionService,
  type GatewayProjectionConnection,
} from "../projection/service";
import { GatewayChangeBus } from "./changeBus";
import { migrateGatewayStore } from "./migrations";
import { applyGatewayDurableTestSchema } from "./tests/durableTestSchema";
import { countAfterCommitObligations } from "./repos/afterCommitObligations";
import { CutoverDrainFence } from "./cutoverDrainFence";
import {
  acquireLegacyConsumerOwnership,
  LegacyConsumerFenceError,
  resolveLegacyOwnerLockPath,
} from "./legacyConsumerFence";
import {
  createPluginDbClientAdapter,
  getPluginDbAdapterMetadata,
} from "./pluginDbClientAdapter";
import type { GatewayPluginDbClient } from "./pluginDbClient";
import { GatewayStreamDb } from "./streamDb";

const tempDirs: string[] = [];

afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop()!;
    rmSync(dir, { recursive: true, force: true });
  }
});

function createNoopProjectionConnection(): GatewayProjectionConnection {
  return {
    ready: Promise.resolve(),
    subscribeProjections: () => () => undefined,
    ackProjection: () => undefined,
    close: () => undefined,
  };
}

function makeMessageEvent(messageId: string, seq: number): CanonicalProjectionEvent {
  return {
    eventId: `message:${messageId}`,
    kind: "message.accepted",
    version: 1,
    daemonEpoch: "epoch_1",
    seq,
    occurredAt: 1_700_000_000_000 + seq,
    payload: {
      messageId,
      scope: "dm",
      fromName: "sender-a",
      toAgentId: "agent-b",
      body: `hello ${messageId}`,
      createdAt: 1_700_000_000_000 + seq,
    },
  };
}

async function seedLegacyObligationsAndReceipt(db: Client): Promise<void> {
  // Seed one pending obligation and one failed obligation in gateway_after_commit_obligations.
  await db.execute({
    sql: `INSERT INTO gateway_after_commit_obligations
          (event_id, daemon_epoch, seq, kind, message_id, event_json, state, attempts, last_error, created_at, updated_at)
          VALUES ('message:m_ob_pending', 'epoch_1', 1, 'message.accepted', 'm_ob_pending', ?, 'pending', 0, NULL, 1700000000001, 1700000000001)`,
    args: [JSON.stringify(makeMessageEvent("m_ob_pending", 1))],
  });
  await db.execute({
    sql: `INSERT INTO gateway_after_commit_obligations
          (event_id, daemon_epoch, seq, kind, message_id, event_json, state, attempts, last_error, created_at, updated_at)
          VALUES ('message:m_ob_failed', 'epoch_1', 2, 'message.accepted', 'm_ob_failed', ?, 'failed', 3, 'projection_error', 1700000000002, 1700000000002)`,
    args: [JSON.stringify(makeMessageEvent("m_ob_failed", 2))],
  });

  // Seed one merge_pending hook receipt in gateway_hook_receipt_completion.
  await db.execute({
    sql: `INSERT INTO gateway_hook_receipt_completion
          (message_id, invocation_id, state, claimed_at, completed_at, metadata_patch_json, executed_by_json, last_error, attempts, merge_attempts)
          VALUES ('m_receipt_pending', 'inv_1', 'merge_pending', 1000, 1001, '{"tagged":true}', '[]', NULL, 1, 0)`,
    args: [],
  });
}

function writeDurableFencePhase(ownerLockPath: string, phase: string, generation = 1): void {
  const raw = new DatabaseSync(ownerLockPath);
  try {
    raw.exec(`
      UPDATE gateway_cutover_generation_fence
      SET generation = ${generation}, phase = '${phase}'
      WHERE singleton = 1;
    `);
  } finally {
    raw.close();
  }
}

describe("legacy consumer startup fence (hooks + projection)", () => {
  it("blocks real hooks & projection startup replay across draining, fenced, cutover_complete, and unresolved effects, then allows coordinated startup & replay after explicit rollback", async () => {
    const dir = mkdtempSync(join(tmpdir(), "t1868-legacy-fence-"));
    tempDirs.push(dir);
    const gatewayDbPath = join(dir, "gateway.db");
    const ownerLockPath = join(dir, "gateway-processing-owner.sqlite3");
    const db = createClient({ url: `file:${gatewayDbPath}` });

    try {
      await migrateGatewayStore(db);
      await applyGatewayDurableTestSchema(db);
      await seedLegacyObligationsAndReceipt(db);

      const replayedByProjection: string[] = [];
      const mergeDaemon = vi.fn(async () => undefined);

      const attemptStartBoth = async () => {
        const hooks = await createGatewayHookService({
          db,
          nexusHome: dir,
          ownerLockPath,
          mergeDaemon,
          retryInitialDelayMs: 60_000,
          retryMaxDelayMs: 60_000,
        });
        try {
          const projection = new GatewayProjectionService(
            db,
            createNoopProjectionConnection(),
            new GatewayChangeBus(),
            {
              ownerLockPath,
              afterReceipt: async (event) => {
                const messageId = String((event.payload as { messageId?: string }).messageId ?? "");
                replayedByProjection.push(messageId);
                await hooks.afterReceipt(event);
              },
            },
          );
          await projection.start();
          return { hooks, projection };
        } catch (error) {
          await hooks.close();
          throw error;
        }
      };

      // 1. Phase = draining (active CutoverDrainFence holds gateway_processing_owner):
      //    Both hooks and projection MUST fail closed with zero replay.
      const fence = CutoverDrainFence.acquire({
        ownerLockPath,
        stateDbPaths: [gatewayDbPath],
      });
      try {
        await expect(attemptStartBoth()).rejects.toThrow(LegacyConsumerFenceError);

        const directProjection = new GatewayProjectionService(
          db,
          createNoopProjectionConnection(),
          new GatewayChangeBus(),
          {
            ownerLockPath,
            afterReceipt: async (event) => {
              replayedByProjection.push(String((event.payload as { messageId?: string }).messageId ?? ""));
            },
          },
        );
        await expect(directProjection.start()).rejects.toThrow(LegacyConsumerFenceError);
        await directProjection.close();
      } finally {
        fence.release();
      }
      expect(replayedByProjection).toEqual([]);
      expect(mergeDaemon).not.toHaveBeenCalled();
      expect(await countAfterCommitObligations(db, { states: ["pending", "failed"] })).toBe(2);

      // 2. Phase = fenced (lock released after crash/handoff):
      //    Durable fence still blocks both hooks and projection startup replay.
      writeDurableFencePhase(ownerLockPath, "fenced", 2);
      await expect(attemptStartBoth()).rejects.toMatchObject({
        name: "LegacyConsumerFenceError",
        code: "cutover_fenced",
        phase: "fenced",
      });
      const fencedProjection = new GatewayProjectionService(
        db,
        createNoopProjectionConnection(),
        new GatewayChangeBus(),
        {
          ownerLockPath,
          afterReceipt: async () => {
            replayedByProjection.push("should_not_run");
          },
        },
      );
      await expect(fencedProjection.start()).rejects.toMatchObject({
        name: "LegacyConsumerFenceError",
        code: "cutover_fenced",
        phase: "fenced",
      });
      await fencedProjection.close();
      expect(replayedByProjection).toEqual([]);
      expect(mergeDaemon).not.toHaveBeenCalled();
      expect(await countAfterCommitObligations(db, { states: ["pending", "failed"] })).toBe(2);

      // 3. Phase = cutover_complete (lock released):
      //    Both hooks and projection MUST remain permanently blocked.
      writeDurableFencePhase(ownerLockPath, "cutover_complete", 3);
      await expect(attemptStartBoth()).rejects.toMatchObject({
        name: "LegacyConsumerFenceError",
        code: "cutover_fenced",
        phase: "cutover_complete",
      });
      expect(replayedByProjection).toEqual([]);
      expect(mergeDaemon).not.toHaveBeenCalled();
      expect(await countAfterCommitObligations(db, { states: ["pending", "failed"] })).toBe(2);

      // 4. Unresolved side effects table present with an active row even if phase = rolled_back:
      //    Must still fail closed until reconciled (deleted from gateway_cutover_unresolved_effects).
      writeDurableFencePhase(ownerLockPath, "rolled_back", 4);
      const raw = new DatabaseSync(ownerLockPath);
      try {
        raw.exec(`
          INSERT INTO gateway_cutover_unresolved_effects
            (work_key, generation, lane, payload_digest, reason, fenced_at)
          VALUES ('node1:job:j1', 4, 'lane-1', 'digest-1', 'handler_timeout', 1500);
        `);
      } finally {
        raw.close();
      }
      await expect(attemptStartBoth()).rejects.toMatchObject({
        name: "LegacyConsumerFenceError",
        code: "unresolved_effects",
      });
      expect(replayedByProjection).toEqual([]);
      expect(mergeDaemon).not.toHaveBeenCalled();

      // Reconcile (clear) the unresolved effect so explicit rollback is clean.
      const rawReconcile = new DatabaseSync(ownerLockPath);
      try {
        rawReconcile.exec(
          "DELETE FROM gateway_cutover_unresolved_effects WHERE work_key = 'node1:job:j1'",
        );
      } finally {
        rawReconcile.close();
      }

      // 5a. Phase = rolled_back (and zero unresolved effects):
      //     Standalone GatewayProjectionService starts cleanly and replays BOTH pending and failed
      //     projection_after_commit_obligations through afterReceipt.
      const rolledBackProjection = new GatewayProjectionService(
        db,
        createNoopProjectionConnection(),
        new GatewayChangeBus(),
        {
          ownerLockPath,
          afterReceipt: async (event) => {
            replayedByProjection.push(String((event.payload as { messageId?: string }).messageId ?? ""));
          },
        },
      );
      await rolledBackProjection.start();
      try {
        // Competing CutoverDrainFence MUST fail while projection holds gateway_processing_owner.
        expect(() =>
          CutoverDrainFence.acquire({
            ownerLockPath,
            stateDbPaths: [gatewayDbPath],
          }),
        ).toThrow();
        expect(replayedByProjection.sort()).toEqual(["m_ob_failed", "m_ob_pending"]);
        expect(await countAfterCommitObligations(db, { states: ["pending", "failed"] })).toBe(0);
      } finally {
        await rolledBackProjection.close();
      }

      // 5b. Coordinated GatewayHookService + GatewayProjectionService startup in the SAME process
      //     (matching gateway-serve-impl.mjs:206-208) shares gateway_processing_owner without self-deadlock,
      //     blocks competing CutoverDrainFence, and replays pending hook_receipt_completion merges!
      const { hooks, projection } = await attemptStartBoth();
      try {
        expect(() =>
          CutoverDrainFence.acquire({
            ownerLockPath,
            stateDbPaths: [gatewayDbPath],
          }),
        ).toThrow();

        await hooks.receiptProcessor.settled();

        // Pre-existing merge_pending hook receipt was replayed and completed!
        const receiptRow = (await db.execute(
          "SELECT state, merge_attempts FROM gateway_hook_receipt_completion WHERE message_id = 'm_receipt_pending'",
        )).rows[0];
        expect(receiptRow).toMatchObject({
          state: "completed",
          merge_attempts: 1,
        });
      } finally {
        await projection.close();
        await hooks.close();
      }

      // After both consumers close, gateway_processing_owner is cleanly released and re-acquirable.
      const postCloseFence = CutoverDrainFence.acquire({
        ownerLockPath,
        stateDbPaths: [gatewayDbPath],
      });
      postCloseFence.release();
    } finally {
      db.close();
    }
  });

  it("fails closed on PRAGMA database_list errors, missing/malformed main DB discovery (even with explicit ownerLockPath), and only grants no-op lease for positively identified memory DB", async () => {
    const throwingDb = {
      execute: async () => {
        throw new Error("database locked");
      },
    } as unknown as Client;

    // 1. PRAGMA database_list throwing with empty env MUST fail closed (never no-op lease).
    await expect(
      acquireLegacyConsumerOwnership({ db: throwingDb, env: {} }),
    ).rejects.toMatchObject({
      name: "LegacyConsumerFenceError",
      code: "invalid_owner_lock_path",
    });

    // 2. PRAGMA database_list throwing WITH explicit ownerLockPath MUST still fail closed for alias protection.
    await expect(
      acquireLegacyConsumerOwnership({
        db: throwingDb,
        ownerLockPath: "/tmp/explicit-owner.sqlite3",
        env: {},
      }),
    ).rejects.toMatchObject({
      name: "LegacyConsumerFenceError",
      code: "invalid_owner_lock_path",
    });

    // 3. Missing main entry, null file, or relative path MUST fail closed.
    for (const badRows of [
      [],
      [{ seq: 0, name: "temp", file: "" }],
      [{ seq: 0, name: "main", file: null }],
      [{ seq: 0, name: "main", file: "relative/gateway.db" }],
    ]) {
      const malformedDb = {
        execute: async () => ({ rows: badRows }),
      } as unknown as Client;
      await expect(
        acquireLegacyConsumerOwnership({ db: malformedDb, env: {} }),
      ).rejects.toMatchObject({
        name: "LegacyConsumerFenceError",
        code: "invalid_owner_lock_path",
      });
    }

    // 4. Positively identified in-memory DB with no explicit ownerLockPath grants no-op lease cleanly.
    const memDb = createClient({ url: ":memory:" });
    try {
      const lease = await acquireLegacyConsumerOwnership({ db: memDb, env: {} });
      expect(lease.ownerLockPath).toBeNull();
      lease.assertStillAllowed();
      lease.release();
    } finally {
      memDb.close();
    }

    // 5. Post-cutover PluginDbClientAdapter grants a no-op lease when no explicit lock path is
    // requested, and FAILS CLOSED if an explicit ownerLockPath override is provided (cannot run
    // PRAGMA database_list to verify inode-alias safety before opening a local SQLite lock file).
    const pluginClient = createPluginDbClientAdapter({
      async query() {
        return { columns: [], rows: [], truncated: false };
      },
      async execute() {
        return { totalChanges: 0, statementChanges: [0], elapsedMs: 0 };
      },
      async batch() {
        return { totalChanges: 0, statementChanges: [], elapsedMs: 0 };
      },
    } as unknown as GatewayPluginDbClient);
    const pluginLease = await acquireLegacyConsumerOwnership({ db: pluginClient, env: {} });
    expect(pluginLease.ownerLockPath).toBeNull();
    pluginLease.assertStillAllowed();
    pluginLease.release();

    await expect(
      acquireLegacyConsumerOwnership({
        db: pluginClient,
        ownerLockPath: "/tmp/unverifiable-explicit-lock.sqlite3",
        env: {},
      }),
    ).rejects.toMatchObject({
      name: "LegacyConsumerFenceError",
      code: "invalid_owner_lock_path",
    });
    await expect(
      resolveLegacyOwnerLockPath({
        db: pluginClient,
        env: { NEXUS_GATEWAY_OWNER_LOCK_PATH: "/tmp/unverifiable-env-lock.sqlite3" },
      }),
    ).rejects.toMatchObject({
      name: "LegacyConsumerFenceError",
      code: "invalid_owner_lock_path",
    });
  });

  it("refuses direct and hardlink owner-lock aliases to external NEXUS_STREAM_DB_PATH for both GatewayHookService and GatewayProjectionService (plus ProcessingService)", async () => {
    const nexusHome = mkdtempSync(join(tmpdir(), "nexus-stream-alias-home-"));
    const customStreamDir = mkdtempSync(join(tmpdir(), "nexus-stream-custom-"));
    const hardlinkDir = mkdtempSync(join(tmpdir(), "nexus-stream-hardlink-"));
    tempDirs.push(nexusHome, customStreamDir, hardlinkDir);
    mkdirSync(join(nexusHome, "gateway"), { recursive: true });

    const customStreamPath = join(customStreamDir, "stream.db");
    const streamDb = new GatewayStreamDb({ dbPath: customStreamPath });
    streamDb.close();

    const hardlinkPath = join(hardlinkDir, "aliased-owner.lock");
    linkSync(customStreamPath, hardlinkPath);

    const adapter = createPluginDbClientAdapter(
      {
        async query() {
          return { columns: [], rows: [], truncated: false };
        },
        async execute() {
          return { totalChanges: 0, statementChanges: [0], elapsedMs: 0 };
        },
        async batch() {
          return { totalChanges: 0, statementChanges: [], elapsedMs: 0 };
        },
      } as unknown as GatewayPluginDbClient,
      { nexusHome },
    );
    expect(getPluginDbAdapterMetadata(adapter)?.nexusHome).toBe(nexusHome);

    const streamEnvValue = `file:${customStreamPath}`;

    // 1. Direct and hardlink aliases rejected via explicit env passed to acquireLegacyConsumerOwnership.
    for (const aliasPath of [customStreamPath, hardlinkPath]) {
      await expect(
        acquireLegacyConsumerOwnership({
          db: adapter,
          env: {
            NEXUS_STREAM_DB_PATH: streamEnvValue,
            NEXUS_GATEWAY_OWNER_LOCK_PATH: aliasPath,
          },
        }),
      ).rejects.toMatchObject({
        name: "LegacyConsumerFenceError",
        code: "invalid_owner_lock_path",
      });
    }

    // 2. Direct and hardlink aliases rejected on real GatewayHookService, GatewayProjectionService,
    // and ProcessingService when configured via process.env (exact production boot path).
    const prevStreamEnv = process.env.NEXUS_STREAM_DB_PATH;
    const prevLockEnv = process.env.NEXUS_GATEWAY_OWNER_LOCK_PATH;
    try {
      process.env.NEXUS_STREAM_DB_PATH = streamEnvValue;
      for (const aliasPath of [customStreamPath, hardlinkPath]) {
        process.env.NEXUS_GATEWAY_OWNER_LOCK_PATH = aliasPath;

        await expect(
          createGatewayHookService({
            db: adapter,
            nexusHome,
            mergeDaemon: async () => undefined,
          }),
        ).rejects.toMatchObject({
          name: "LegacyConsumerFenceError",
          code: "invalid_owner_lock_path",
        });

        const projectionService = new GatewayProjectionService({
          db: adapter,
          changeBus: new GatewayChangeBus(),
          connection: createNoopProjectionConnection(),
          afterCommit: async () => undefined,
        });
        await expect(projectionService.start()).rejects.toMatchObject({
          name: "LegacyConsumerFenceError",
          code: "invalid_owner_lock_path",
        });
        await projectionService.close();

        const processingService = new ProcessingService({
          db: adapter,
          ownershipUrl: `file:${aliasPath}`,
          definitions: [
            {
              generation: "gen_ext_stream_alias",
              events: ["agent.output"],
              optional: { identity: "recorder", generation: "v1" },
            },
          ],
        });
        await expect(processingService.start()).rejects.toMatchObject({
          name: "ProcessingAdapterError",
          code: "invalid_request",
        });
        await processingService.close();
      }
    } finally {
      if (prevStreamEnv === undefined) delete process.env.NEXUS_STREAM_DB_PATH;
      else process.env.NEXUS_STREAM_DB_PATH = prevStreamEnv;
      if (prevLockEnv === undefined) delete process.env.NEXUS_GATEWAY_OWNER_LOCK_PATH;
      else process.env.NEXUS_GATEWAY_OWNER_LOCK_PATH = prevLockEnv;
    }

    // Verify stream.db was NEVER mutated with a gateway_processing_owner table.
    const checkDb = new DatabaseSync(customStreamPath);
    try {
      const ownerTable = checkDb
        .prepare(
          "SELECT 1 AS ok FROM sqlite_master WHERE type = 'table' AND name = 'gateway_processing_owner'",
        )
        .get() as { ok?: number } | undefined;
      expect(ownerTable).toBeUndefined();
    } finally {
      checkDb.close();
    }
  });
});

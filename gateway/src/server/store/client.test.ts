import { execFile, spawn } from "node:child_process";
import { existsSync } from "node:fs";
import { mkdir, mkdtemp, readdir, readlink, symlink, writeFile } from "node:fs/promises";
import { homedir, tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { promisify } from "node:util";

import { createClient, LibsqlBatchError, type Client, type InArgs, type InStatement, type TransactionMode } from "@libsql/client";
import { afterEach, describe, expect, it, vi } from "vitest";

import { removeTempPath } from "../../test/removeTempPath";
import {
  closeGatewayStore,
  createGatewayStore,
  getGatewayStore,
  readSqliteStorageMetrics,
  runIncrementalVacuumBatch,
  shouldUseDaemonPluginDb,
} from "./client";
import { ThreadClient } from "./threadClient";
import { pruneProjectionEventsBatch } from "./repos/events";
import { GatewayStoreConfigError } from "./config";
import { CURRENT_GATEWAY_SCHEMA_VERSION } from "./migrations";

const temporaryDirectories: string[] = [];
const gatewayRoot = resolve(dirname(fileURLToPath(import.meta.url)), "../../..");

afterEach(async () => {
  await closeGatewayStore();
  await Promise.all(
    temporaryDirectories.splice(0).map((directory) =>
      removeTempPath(directory, { recursive: true }),
    ),
  );
});

async function temporaryStoreUrl(): Promise<string> {
  const directory = await mkdtemp(join(tmpdir(), "nexus-gateway-store-"));
  temporaryDirectories.push(directory);
  return `file:${join(directory, "gateway.db")}`;
}

describe("Gateway canonical store client", () => {
  it("opens one process-wide migrated client", async () => {
    const url = await temporaryStoreUrl();
    const first = await getGatewayStore({ NEXUS_GATEWAY_DB: url });
    const second = await getGatewayStore({ NEXUS_GATEWAY_DB: "file:/ignored-after-open.db" });

    expect(second).toBe(first);
    const schema = await first.execute(
      "SELECT version FROM gateway_schema_migrations ORDER BY version",
    );
    expect(schema.rows.map((row) => Number(row.version))).toEqual([
      CURRENT_GATEWAY_SCHEMA_VERSION,
    ]);
  });

  it("joins the SQLite worker in a standalone process with no other referenced handles", async () => {
    const url = await temporaryStoreUrl();
    const script = join(dirname(url.slice(5)), "standalone.mts");
    const store = pathToFileURL(join(gatewayRoot, "src/server/store/client.ts")).href;
    await writeFile(script, `
      import { getGatewayStore, closeGatewayStore } from ${JSON.stringify(store)};
      const db = await getGatewayStore();
      await db.execute("SELECT 1");
      await closeGatewayStore();
      console.log("joined");
    `);
    const { stdout } = await promisify(execFile)(process.execPath, ["--import", "tsx", script], {
      cwd: gatewayRoot, env: { ...process.env, NEXUS_GATEWAY_DB: url }, timeout: 5000,
    });
    expect(stdout.trim()).toBe("joined");
  });

  it("preserves libSQL row indexes, named values, blobs and transaction errors through the worker", async () => {
    const db = await getGatewayStore({ NEXUS_GATEWAY_DB: await temporaryStoreUrl() });
    const result = await db.execute("SELECT 1 AS n, 2 AS n, x'00ff' AS bytes");
    const row = result.rows[0]!;
    expect(row.length).toBe(3);
    expect(row[1]).toBe(2);
    expect(row.n).toBe(1);
    expect(new Uint8Array(row.bytes as ArrayBuffer)).toEqual(new Uint8Array([0, 255]));
    expect(result.toJSON()).toMatchObject({ rows: [[1, 2, "AP8="]] });
    const tx = await db.transaction("write");
    await tx.execute("CREATE TABLE worker_unique (id INTEGER PRIMARY KEY)");
    await tx.execute("INSERT INTO worker_unique VALUES (1)");
    await expect(tx.execute("INSERT INTO worker_unique VALUES (1)")).rejects.toMatchObject({ code: expect.stringContaining("CONSTRAINT") });
    await tx.rollback();
    await expect(db.execute("SELECT * FROM worker_unique")).rejects.toThrow();
  });

  it("uses WAL and preserves canonical rows after close and reopen", async () => {
    const url = await temporaryStoreUrl();
    const first = await createGatewayStore({ url });
    const journal = await first.execute("PRAGMA journal_mode");
    expect(String(journal.rows[0]?.journal_mode).toLowerCase()).toBe("wal");
    await first.execute({
      sql: `INSERT INTO gateway_principals
            (principal_id, kind, access, created_at)
            VALUES (?, ?, ?, ?)`,
      args: ["h_alpha", "local.human", "admin", 1],
    });
    first.close();

    const reopened = await createGatewayStore({ url });
    const principals = await reopened.execute("SELECT principal_id, kind FROM gateway_principals");
    expect(principals.rows).toMatchObject([{ principal_id: "h_alpha", kind: "local.human" }]);
    reopened.close();
  });

  it("configures bounded writer waiting and normal synchronization", async () => {
    const url = await temporaryStoreUrl();
    const db = await createGatewayStore({ url });

    const busy = await db.execute("PRAGMA busy_timeout");
    const synchronous = await db.execute("PRAGMA synchronous");
    expect(Number(busy.rows[0]?.timeout)).toBe(5000);
    expect(Number(synchronous.rows[0]?.synchronous)).toBe(1);
    db.close();
  });

  it("queues same-process work without blocking the transaction owner", async () => {
    const url = await temporaryStoreUrl();
    const db = await createGatewayStore({ url });
    await db.execute("CREATE TABLE serialized_writes (value TEXT PRIMARY KEY)");

    const tx = await db.transaction("write");
    await tx.execute("INSERT INTO serialized_writes (value) VALUES ('transaction')");
    let concurrentState: "pending" | "fulfilled" | "rejected" = "pending";
    const concurrent = db.execute(
      "INSERT INTO serialized_writes (value) VALUES ('concurrent')",
    ).then(
      (result) => {
        concurrentState = "fulfilled";
        return result;
      },
      (error: unknown) => {
        concurrentState = "rejected";
        throw error;
      },
    );

    await new Promise((resolve) => setTimeout(resolve, 25));
    expect(concurrentState).toBe("pending");
    await tx.commit();
    await expect(concurrent).resolves.toMatchObject({ rowsAffected: 1 });
    expect(concurrentState).toBe("fulfilled");

    const rows = await db.execute("SELECT value FROM serialized_writes ORDER BY value");
    expect(rows.rows.map((row) => String(row.value))).toEqual([
      "concurrent",
      "transaction",
    ]);
    db.close();
  });

  it("releases queued work after an interactive transaction is closed", async () => {
    const url = await temporaryStoreUrl();
    const db = await createGatewayStore({ url });
    await db.execute("CREATE TABLE closed_transactions (value TEXT PRIMARY KEY)");

    const rolledBack = await db.transaction("write");
    await rolledBack.execute(
      "INSERT INTO closed_transactions (value) VALUES ('rolled-back')",
    );
    const afterRollback = db.execute(
      "INSERT INTO closed_transactions (value) VALUES ('after-rollback')",
    );
    await rolledBack.rollback();
    await expect(afterRollback).resolves.toMatchObject({ rowsAffected: 1 });

    const closed = await db.transaction("write");
    await closed.execute("INSERT INTO closed_transactions (value) VALUES ('closed')");
    const afterClose = db.execute(
      "INSERT INTO closed_transactions (value) VALUES ('after-close')",
    );
    closed.close();
    await expect(afterClose).resolves.toMatchObject({ rowsAffected: 1 });

    const rows = await db.execute("SELECT value FROM closed_transactions ORDER BY value");
    expect(rows.rows.map((row) => String(row.value))).toEqual([
      "after-close",
      "after-rollback",
    ]);
    db.close();
  });

  it("waits for a concurrent initializer before applying WAL without retrying", async () => {
    const url = await temporaryStoreUrl();
    const lock = await holdExclusiveStoreLock(url);
    const startedAt = Date.now();
    try {
      const db = await createGatewayStore({ url });
      expect(Date.now() - startedAt).toBeGreaterThanOrEqual(250);
      const schema = await db.execute(
        "SELECT version FROM gateway_schema_migrations ORDER BY version",
      );
      expect(schema.rows.map((row) => Number(row.version))).toEqual([
        CURRENT_GATEWAY_SCHEMA_VERSION,
      ]);
      db.close();
    } finally {
      await lock.exit;
    }
  });

  it("refuses plain, encoded, symlinked, and malformed live-home URLs before mkdir or open", async () => {
    // Disposable simulated operator home ensures a failing regression never touches real ~/.nexus.
    const simHome = await mkdtemp(join(tmpdir(), "nexus-sim-operator-home-"));
    temporaryDirectories.push(simHome);
    const simLiveDir = join(simHome, ".nexus");
    const simSubdir = join(simHome, "subdir");
    await mkdir(simLiveDir, { recursive: true });
    await mkdir(simSubdir, { recursive: true });
    const simLiveDb = join(simLiveDir, "gateway.db");

    const aliasDir = await mkdtemp(join(tmpdir(), "nexus-sim-alias-"));
    temporaryDirectories.push(aliasDir);
    const symlinkTarget = join(aliasDir, "sym link");
    await symlink(simLiveDir, symlinkTarget);
    const subdirAlias = join(aliasDir, "to-home-subdir");
    await symlink(simSubdir, subdirAlias);
    const backslashAlias = process.platform === "win32" ? null : join(aliasDir, "safe\\alias");
    if (backslashAlias) {
      await symlink(simLiveDir, backslashAlias);
    }
    const loopA = join(aliasDir, "loop-a");
    const loopB = join(aliasDir, "loop-b");
    await symlink(loopB, loopA);
    await symlink(loopA, loopB);

    const encodedSlashesLiveDb = simLiveDb
      .replaceAll("/", "%2f")
      .replace("%2f.nexus", "%2f%2enexus");

    const blockedUrls = [
      `file:${simLiveDb}`,
      `file://${simLiveDb}`,
      `file://localhost${simLiveDb}`,
      `file://%6cocalhost${simLiveDb}`,
      `FILE:${simLiveDb}`,
      `file:${simHome}/%2enexus/gateway.db`,
      `file://${simHome}/%2enexus/gateway.db`,
      `file://localhost${simHome}/%2enexus/gateway.db`,
      `file:${encodedSlashesLiveDb}`,
      `file:${simHome}/%2enexus%2fgateway.db`,
      `file:${simHome}/sub/%2e%2e/%2enexus/gateway.db`,
      `file:${aliasDir}/sym%20link/gateway.db`,
      `file:${aliasDir}%2fsym%20link%2fgateway.db`,
      // Symlink to operator-home subdir followed by `/../.nexus` (plain and encoded):
      // lexical `resolve()` would collapse `..` into `aliasDir`, whereas OS traversal hits `.nexus`.
      `file:${subdirAlias}/../.nexus/gateway.db`,
      `file:${subdirAlias}/%2e%2e/%2enexus/gateway.db`,
      ...(backslashAlias ? [`file:${aliasDir}/safe%5calias/gateway.db`] : []),
      // Symlink loop and ambiguous `..` after non-existent segment must fail closed.
      `file:${loopA}/gateway.db`,
      `file:${subdirAlias}/absent/../../.nexus/gateway.db`,
      // Malformed / unsupported representations must fail closed before mkdir or open.
      `file:${simLiveDb}?mode=rwc`,
      `file:${simLiveDb}#frag`,
      `file:${simHome}/%ZZ/gateway.db`,
      `file://remote.invalid${simLiveDb}`,
      `file://user@localhost${simLiveDb}`,
      `file://localhost:8080${simLiveDb}`,
    ];

    const ensureDirSpy = vi.fn(async () => {
      throw new Error("mkdir must not run for blocked URL");
    });
    const openSpy = vi.fn(() => {
      throw new Error("open must not run for blocked URL");
    });
    const simDeps = { operatorHome: simHome, ensureDir: ensureDirSpy, open: openSpy };

    for (const url of blockedUrls) {
      await expect(createGatewayStore({ url }, openSpy, simDeps)).rejects.toThrow(
        GatewayStoreConfigError,
      );
      expect(() => getGatewayStore({ NEXUS_GATEWAY_DB: url }, simDeps)).toThrow(
        GatewayStoreConfigError,
      );
    }
    expect(() => getGatewayStore({ NEXUS_HOME: simLiveDir }, simDeps)).toThrow(
      GatewayStoreConfigError,
    );

    // Default operatorHome guard also blocks live ~/.nexus via createGatewayStore and getGatewayStore
    // without touching disk (all I/O intercepted by spies).
    const realHome = homedir();
    const realDeps = { ensureDir: ensureDirSpy, open: openSpy };
    await expect(
      createGatewayStore({ url: `file:${realHome}/%2enexus/gateway.db` }, openSpy, realDeps),
    ).rejects.toThrow(GatewayStoreConfigError);
    expect(() => getGatewayStore({}, realDeps)).toThrow(GatewayStoreConfigError);
    expect(() =>
      getGatewayStore({ NEXUS_GATEWAY_DB: "file:~/%2enexus/gateway.db" }, realDeps),
    ).toThrow(GatewayStoreConfigError);

    expect(ensureDirSpy).not.toHaveBeenCalled();
    expect(openSpy).not.toHaveBeenCalled();
    expect(existsSync(simLiveDb)).toBe(false);
  });

  it("supports encoded temp paths, single-pass double-encoding identity, NEXUS_HOME, and :memory:", async () => {
    const tempRoot = await mkdtemp(join(tmpdir(), "nexus-encoded-temp-"));
    temporaryDirectories.push(tempRoot);

    // Valid encoded temporary path: mkdir and driver agree on the exact single-decoded path.
    const encodedTempUrl = `file:${tempRoot}/encoded%20dir/nested%2fsub/gateway.db`;
    const encodedDb = await createGatewayStore({ url: encodedTempUrl });
    await expect(encodedDb.execute("SELECT 1")).resolves.toMatchObject({ rows: [{ 1: 1 }] });
    encodedDb.close();
    expect(existsSync(join(tempRoot, "encoded dir", "nested", "sub", "gateway.db"))).toBe(true);
    expect(existsSync(join(tempRoot, "encoded%20dir"))).toBe(false);

    // Outside-home positive: symlink-to-outside-subdir + `/../safe/gateway.db` resolves in
    // component order outside the simulated operator home so guard, mkdir, and SQLite agree.
    const outsideRoot = await mkdtemp(join(tmpdir(), "nexus-outside-root-"));
    temporaryDirectories.push(outsideRoot);
    const outsideSubdir = join(outsideRoot, "sub");
    await mkdir(outsideSubdir, { recursive: true });
    const outsideAliasDir = await mkdtemp(join(tmpdir(), "nexus-outside-alias-"));
    temporaryDirectories.push(outsideAliasDir);
    const outsideLink = join(outsideAliasDir, "to-outside-sub");
    await symlink(outsideSubdir, outsideLink);

    const simHome = await mkdtemp(join(tmpdir(), "nexus-double-encode-home-"));
    temporaryDirectories.push(simHome);
    const simLiveDir = join(simHome, ".nexus");
    await mkdir(simLiveDir, { recursive: true });

    const outsideSymlinkDb = await createGatewayStore(
      { url: `file:${outsideLink}/../safe/gateway.db` },
      undefined,
      { operatorHome: simHome },
    );
    await expect(outsideSymlinkDb.execute("SELECT 1")).resolves.toMatchObject({ rows: [{ 1: 1 }] });
    outsideSymlinkDb.close();
    expect(existsSync(join(outsideRoot, "safe", "gateway.db"))).toBe(true);
    expect(existsSync(join(outsideAliasDir, "safe"))).toBe(false);

    // Double-encoding identity control: %252enexus decodes ONCE to literal %2enexus (not .nexus),
    // and %2520 decodes ONCE to literal %20 (not a space).
    const doubleEncodedLiveLookalike = await createGatewayStore(
      { url: `file:${simHome}/%252enexus/gateway.db` },
      undefined,
      { operatorHome: simHome },
    );
    await expect(doubleEncodedLiveLookalike.execute("SELECT 1")).resolves.toMatchObject({
      rows: [{ 1: 1 }],
    });
    doubleEncodedLiveLookalike.close();
    expect(existsSync(join(simHome, "%2enexus", "gateway.db"))).toBe(true);
    expect(existsSync(join(simLiveDir, "gateway.db"))).toBe(false);

    const literalPercentDb = await createGatewayStore({
      url: `file:${tempRoot}/dir%2520literal/gateway.db`,
    });
    await expect(literalPercentDb.execute("SELECT 1")).resolves.toMatchObject({ rows: [{ 1: 1 }] });
    literalPercentDb.close();
    expect(existsSync(join(tempRoot, "dir%20literal", "gateway.db"))).toBe(true);
    expect(existsSync(join(tempRoot, "dir literal"))).toBe(false);
    expect(existsSync(join(tempRoot, "dir%2520literal"))).toBe(false);

    // In-memory stores skip parent-directory creation cleanly.
    const ensureDirSpy = vi.fn(async () => undefined);
    const memDb = await createGatewayStore({ url: ":memory:" }, undefined, {
      ensureDir: ensureDirSpy,
    });
    await expect(memDb.execute("SELECT 1")).resolves.toMatchObject({ rows: [{ 1: 1 }] });
    memDb.close();
    const sharedMemDb = await createGatewayStore(
      { url: "file::memory:?cache=shared" },
      undefined,
      { ensureDir: ensureDirSpy },
    );
    await expect(sharedMemDb.execute("SELECT 1")).resolves.toMatchObject({ rows: [{ 1: 1 }] });
    sharedMemDb.close();
    expect(ensureDirSpy).not.toHaveBeenCalled();

    // Passing NEXUS_HOME isolates getGatewayStore into that temp directory cleanly.
    const isolatedHome = await mkdtemp(join(tmpdir(), "nexus-isolated-home-"));
    temporaryDirectories.push(isolatedHome);
    const db = await getGatewayStore({ NEXUS_HOME: isolatedHome });
    await expect(db.execute("SELECT 1")).resolves.toMatchObject({ rows: [{ 1: 1 }] });
  });

  it("keeps open database FD count flat and preserves PRAGMAs across many transactions (direct and worker)", async () => {
    const runSweep = async (mode: "direct" | "worker") => {
      const url = await temporaryStoreUrl();
      const dbPath = url.slice("file:".length);
      const db = mode === "direct"
        ? await createGatewayStore({ url })
        : await getGatewayStore({ NEXUS_GATEWAY_DB: url });
      try {
        await db.execute("CREATE TABLE fd_check (id INTEGER PRIMARY KEY, note TEXT NOT NULL)");

        // Warm up WAL + SHM files on the single handle before taking the baseline.
        const warmup = await db.transaction("write");
        await warmup.execute("INSERT INTO fd_check (id, note) VALUES (0, 'warmup')");
        await warmup.commit();

        const baselineFds = await countOpenDatabaseFds(dbPath);
        if (baselineFds !== null) {
          expect(baselineFds).toBeGreaterThan(0);
          expect(baselineFds).toBeLessThanOrEqual(4);
        }

        // Run 120 transactions covering commit, rollback, sync close(), batch(), and statement errors.
        for (let i = 1; i <= 120; i += 1) {
          const tx = await db.transaction("write");
          if (i % 4 === 0) {
            await tx.execute({
              sql: "INSERT INTO fd_check (id, note) VALUES (?, ?)",
              args: [i, `rolled-back-${i}`],
            });
            await tx.rollback();
          } else if (i % 4 === 1) {
            await tx.execute({
              sql: "INSERT INTO fd_check (id, note) VALUES (?, ?)",
              args: [i, `closed-${i}`],
            });
            tx.close();
          } else if (i % 4 === 2) {
            await tx.batch([
              { sql: "INSERT INTO fd_check (id, note) VALUES (?, ?)", args: [i, `batch-${i}`] },
            ]);
            await tx.commit();
          } else {
            await tx.execute({
              sql: "INSERT INTO fd_check (id, note) VALUES (?, ?)",
              args: [i, `committed-${i}`],
            });
            await expect(
              tx.execute({
                sql: "INSERT INTO fd_check (id, note) VALUES (?, ?)",
                args: [i, `dup-${i}`],
              }),
            ).rejects.toMatchObject({ code: expect.stringContaining("CONSTRAINT") });
            await tx.commit();
          }
        }

        const afterFds = await countOpenDatabaseFds(dbPath);
        if (baselineFds !== null && afterFds !== null) {
          expect(afterFds).toBeLessThanOrEqual(baselineFds);
        }

        // Reusing the single configured handle preserves startup PRAGMAs across transactions.
        const busy = await db.execute("PRAGMA busy_timeout");
        const synchronous = await db.execute("PRAGMA synchronous");
        expect(Number(busy.rows[0]?.timeout)).toBe(5000);
        expect(Number(synchronous.rows[0]?.synchronous)).toBe(1);

        const count = await db.execute("SELECT COUNT(*) AS n FROM fd_check");
        // warmup (1) + 30 batch commits + 30 error-recovered commits = 61 rows
        expect(Number(count.rows[0]?.n)).toBe(61);
      } finally {
        if (mode === "direct") {
          db.close();
        } else {
          await closeGatewayStore();
        }
      }

      if (mode === "worker") {
        const closedFds = await countOpenDatabaseFds(dbPath);
        if (closedFds !== null) {
          expect(closedFds).toBe(0);
        }
      }
    };

    await runSweep("direct");
    await runSweep("worker");
  });

  it("supports tx.batch, enforces TRANSACTION_CLOSED, and rejects executeMultiple inside a transaction", async () => {
    const url = await temporaryStoreUrl();
    const db = await createGatewayStore({ url });
    try {
      await db.execute("CREATE TABLE batch_tx (id INTEGER PRIMARY KEY)");

      const tx = await db.transaction("write");
      await tx.batch([
        "INSERT INTO batch_tx (id) VALUES (1)",
        { sql: "INSERT INTO batch_tx (id) VALUES (?)", args: [2] },
      ]);
      await expect(
        tx.batch([
          "INSERT INTO batch_tx (id) VALUES (3)",
          "INSERT INTO batch_tx (id) VALUES (1)",
        ]),
      ).rejects.toBeInstanceOf(LibsqlBatchError);
      await expect(tx.executeMultiple("SELECT 1; SELECT 2;")).rejects.toMatchObject({
        code: "SQLITE_MISUSE",
      });
      await tx.rollback();

      expect(tx.closed).toBe(true);
      await expect(tx.execute("SELECT 1")).rejects.toMatchObject({
        code: "TRANSACTION_CLOSED",
      });
      await expect(tx.commit()).rejects.toMatchObject({
        code: "TRANSACTION_CLOSED",
      });

      const rows = await db.execute("SELECT COUNT(*) AS n FROM batch_tx");
      expect(Number(rows.rows[0]?.n)).toBe(0);
    } finally {
      db.close();
    }
  });

  it("retires the transaction on real SQLITE_FULL engine rollback so queued writes cannot autocommit (direct and worker)", async () => {
    const runFullRollbackCheck = async (mode: "direct" | "worker") => {
      const url = await temporaryStoreUrl();
      const db = mode === "direct"
        ? await createGatewayStore({ url })
        : await getGatewayStore({ NEXUS_GATEWAY_DB: url });
      try {
        await db.execute("CREATE TABLE full_rollback (id INTEGER PRIMARY KEY, body TEXT NOT NULL)");
        const pageCount = Number((await db.execute("PRAGMA page_count")).rows[0]?.page_count ?? 16);
        await db.execute(`PRAGMA max_page_count = ${pageCount + 16}`);

        const tx = await db.transaction("write");
        await tx.execute({
          sql: "INSERT INTO full_rollback (id, body) VALUES (?, ?)",
          args: [1, "first"],
        });

        // Queue a 1 MiB insert that triggers SQLITE_FULL + engine rollback, followed
        // immediately by a small write that must NOT autocommit outside the rolled-back tx.
        const bigWrite = tx.execute({
          sql: "INSERT INTO full_rollback (id, body) VALUES (?, ?)",
          args: [2, "x".repeat(1024 * 1024)],
        });
        const queuedSmallWrite = tx.execute({
          sql: "INSERT INTO full_rollback (id, body) VALUES (?, ?)",
          args: [3, "escaped"],
        });

        await expect(bigWrite).rejects.toMatchObject({ code: "SQLITE_FULL" });
        await expect(queuedSmallWrite).rejects.toMatchObject({ code: "TRANSACTION_CLOSED" });
        expect(tx.closed).toBe(true);
        await expect(tx.rollback()).rejects.toMatchObject({ code: "TRANSACTION_CLOSED" });

        // Neither row 1 (engine-rolled-back) nor row 3 (rejected) may persist.
        const rows = await db.execute("SELECT id FROM full_rollback ORDER BY id");
        expect(rows.rows).toEqual([]);

        // Also verify ON CONFLICT ROLLBACK retires the transaction before a queued write.
        await db.execute("PRAGMA max_page_count = 1073741823");
        await db.execute("INSERT INTO full_rollback (id, body) VALUES (10, 'seed')");
        const tx2 = await db.transaction("write");
        await tx2.execute("INSERT INTO full_rollback (id, body) VALUES (11, 'in-tx')");
        const conflictRollback = tx2.execute(
          "INSERT OR ROLLBACK INTO full_rollback (id, body) VALUES (10, 'dup')",
        );
        const queuedAfterConflict = tx2.execute(
          "INSERT INTO full_rollback (id, body) VALUES (12, 'must-not-autocommit')",
        );
        await expect(conflictRollback).rejects.toMatchObject({
          code: expect.stringContaining("CONSTRAINT"),
        });
        await expect(queuedAfterConflict).rejects.toMatchObject({
          code: "TRANSACTION_CLOSED",
        });
        expect(tx2.closed).toBe(true);

        const remaining = await db.execute("SELECT id FROM full_rollback ORDER BY id");
        expect(remaining.rows.map((r) => Number(r.id))).toEqual([10]);

        // Connection stays healthy and unblocked for subsequent transactions.
        const tx3 = await db.transaction("write");
        await tx3.execute("INSERT INTO full_rollback (id, body) VALUES (13, 'clean-after')");
        await tx3.commit();
        const afterClean = await db.execute("SELECT id FROM full_rollback ORDER BY id");
        expect(afterClean.rows.map((r) => Number(r.id))).toEqual([10, 13]);
      } finally {
        if (mode === "direct") {
          db.close();
        } else {
          await closeGatewayStore();
        }
      }
    };

    await runFullRollbackCheck("direct");
    await runFullRollbackCheck("worker");
  });

  it("retires and poisons the handle when guard probe and rollback cleanup both fail so the next writer never gets false success", async () => {
    const url = await temporaryStoreUrl();
    let failCleanup = false;
    let rawClient: Client | undefined;
    const db = await createGatewayStore({ url }, (config) => {
      const inner = createClient(config);
      rawClient = inner;
      const wrapped: Client = {
        execute(stmt: InStatement, args?: InArgs) {
          const sql = typeof stmt === "string" ? stmt : stmt.sql;
          if (failCleanup && /\b(?:RELEASE SAVEPOINT|ROLLBACK)\b/i.test(sql)) {
            return Promise.reject(new Error("injected I/O cleanup failure"));
          }
          return typeof stmt === "string" ? inner.execute(stmt, args) : inner.execute(stmt);
        },
        batch: (stmts, mode) => inner.batch(stmts, mode),
        migrate: (stmts) => inner.migrate(stmts),
        transaction: (mode?: TransactionMode) => inner.transaction(mode),
        executeMultiple: (sql) => inner.executeMultiple(sql),
        sync: () => inner.sync(),
        close: () => inner.close(),
        reconnect: () => inner.reconnect(),
        get closed() {
          return inner.closed;
        },
        get protocol() {
          return inner.protocol;
        },
      };
      return wrapped;
    });
    const reader = createClient({ url });
    try {
      await db.execute("CREATE TABLE cleanup_fence (id INTEGER PRIMARY KEY)");

      const tx = await db.transaction("write");
      await tx.execute("INSERT INTO cleanup_fence (id) VALUES (1)");

      // Force both the post-error savepoint probe and ROLLBACK cleanup to fail before execution.
      failCleanup = true;
      await expect(
        tx.execute("INSERT INTO cleanup_fence (id) VALUES (1)"),
      ).rejects.toMatchObject({ code: expect.stringContaining("CONSTRAINT") });

      // The next outside writer must reject loudly rather than silently writing into
      // the previous owner's still-open transaction.
      expect(db.closed).toBe(true);
      await expect(
        db.execute("INSERT INTO cleanup_fence (id) VALUES (2)"),
      ).rejects.toMatchObject({ code: "CLIENT_CLOSED" });

      // Independent reader observes zero committed rows.
      const observed = await reader.execute("SELECT id FROM cleanup_fence ORDER BY id");
      expect(observed.rows).toEqual([]);
    } finally {
      reader.close();
      rawClient?.close();
    }
  });

  it("configures auto_vacuum=INCREMENTAL on fresh databases and reclaims freelist pages in bounded batches", async () => {
    const url = await temporaryStoreUrl();
    const db = await createGatewayStore({ url });
    try {
      const initial = await readSqliteStorageMetrics(db);
      expect(initial.autoVacuum).toBe("incremental");
      expect(initial.autoVacuumCode).toBe(2);
      expect(initial.pageSize).toBeGreaterThan(0);
      expect(initial.dbBytes).toBe(initial.pageCount * initial.pageSize);

      // Seed enough payload rows to grow page_count, then delete them to populate freelist.
      const tx = await db.transaction("write");
      for (let i = 0; i < 40; i += 1) {
        await tx.execute({
          sql: `INSERT INTO gateway_durable_events
                (seq, event_id, daemon_epoch, daemon_seq, topic, kind, occurred_at, payload_json, payload_bytes)
                VALUES (?, ?, 'e1', ?, 'projection', 'message.accepted', ?, ?, 4000)`,
          args: [i + 1, `ev-${i}`, i + 1, 1000 + i, "x".repeat(4000)],
        });
      }
      await tx.commit();
      await db.execute("DELETE FROM gateway_durable_events");

      const beforeVacuum = await readSqliteStorageMetrics(db);
      expect(beforeVacuum.freelistCount).toBeGreaterThan(0);

      const batch = await runIncrementalVacuumBatch(db, 4);
      expect(batch.ran).toBe(true);
      expect(batch.reclaimedPages).toBeGreaterThan(0);
      expect(batch.reclaimedPages).toBeLessThanOrEqual(4);

      const afterVacuum = await readSqliteStorageMetrics(db);
      expect(afterVacuum.freelistCount).toBeLessThan(beforeVacuum.freelistCount);
      expect(afterVacuum.pageCount).toBeLessThan(beforeVacuum.pageCount);
    } finally {
      db.close();
    }
  });

  it("skips incremental vacuum cleanly when auto_vacuum is none", async () => {
    const url = await temporaryStoreUrl();
    const raw = createClient({ url });
    try {
      await raw.execute("CREATE TABLE legacy (id INTEGER PRIMARY KEY, body TEXT)");
      await raw.execute("INSERT INTO legacy (body) VALUES (?)", ["x".repeat(8000)]);
      await raw.execute("DELETE FROM legacy");
      const metrics = await readSqliteStorageMetrics(raw);
      expect(metrics.autoVacuum).toBe("none");
      expect(await runIncrementalVacuumBatch(raw, 16)).toEqual({
        ran: false,
        reclaimedPages: 0,
      });
    } finally {
      raw.close();
    }
  });

  it("reclaims full incremental_vacuum batch via ThreadClient without leaving SQLITE_LOCKED on subsequent wal_checkpoint", async () => {
    const url = await temporaryStoreUrl();
    const db = await createGatewayStore({ url }, (config) => new ThreadClient(config));
    try {
      const tx = await db.transaction("write");
      for (let i = 1; i <= 250; i += 1) {
        await tx.execute({
          sql: `INSERT INTO gateway_durable_events
                (seq, event_id, daemon_epoch, daemon_seq, topic, kind, occurred_at, payload_json, payload_bytes)
                VALUES (?, ?, 'e1', ?, 'projection', 'message.accepted', ?, ?, 4000)`,
          args: [i, `ev-${i}`, i, 100 + i, "x".repeat(4000)],
        });
      }
      await tx.commit();

      await db.execute("DELETE FROM gateway_durable_events WHERE seq <= 200");

      const beforeVacuum = await readSqliteStorageMetrics(db);
      expect(beforeVacuum.autoVacuum).toBe("incremental");
      expect(beforeVacuum.freelistCount).toBeGreaterThanOrEqual(64);

      const batch = await runIncrementalVacuumBatch(db, 64);
      expect(batch).toEqual({ ran: true, reclaimedPages: 64 });

      await expect(db.execute("PRAGMA wal_checkpoint(PASSIVE)")).resolves.toMatchObject({
        rows: [expect.objectContaining({ busy: 0 })],
      });
    } finally {
      await db.closeAndJoin();
    }
  });

  it("clears sharedStore after a failed direct open so a later call can recover", async () => {
    const url = await temporaryStoreUrl();
    await closeGatewayStore();
    let attempts = 0;
    const flakyOpen = (config: { url: string }) => {
      attempts += 1;
      if (attempts === 1) {
        throw new Error("simulated early open failure");
      }
      return createClient(config);
    };
    const env = { NEXUS_GATEWAY_DB: url };
    await expect(getGatewayStore(env, { open: flakyOpen })).rejects.toThrow(
      "simulated early open failure",
    );
    await expect(getGatewayStore(env, { open: flakyOpen })).resolves.toBeDefined();
    expect(attempts).toBe(2);
    await closeGatewayStore();
  });

  it("prefers daemon plugin.db mode for managed service starts before daemon files exist", async () => {
    const emptyHome = await mkdtemp(join(tmpdir(), "nexus-empty-managed-home-"));
    temporaryDirectories.push(emptyHome);
    expect(
      shouldUseDaemonPluginDb({
        NEXUS_HOME: emptyHome,
        NEXUS_GATEWAY_DISCOVERY: "write",
        NEXUS_GATEWAY_DAEMON_PLUGIN_DB: "1",
      }),
    ).toBe(true);
    expect(
      shouldUseDaemonPluginDb({
        NEXUS_HOME: emptyHome,
        NEXUS_GATEWAY_DISCOVERY: "write",
        NEXUS_GATEWAY_DAEMON_PLUGIN_DB: "1",
        NEXUS_GATEWAY_DB: `file:${join(emptyHome, "custom.db")}`,
      }),
    ).toBe(false);
    expect(
      shouldUseDaemonPluginDb({
        NEXUS_HOME: emptyHome,
        NEXUS_GATEWAY_DAEMON_PLUGIN_DB: "1",
      }),
    ).toBe(false);
  });
});

async function countOpenDatabaseFds(dbPath: string): Promise<number | null> {
  if (process.platform !== "linux") return null;
  const entries = await readdir("/proc/self/fd");
  let count = 0;
  for (const entry of entries) {
    try {
      const target = await readlink(`/proc/self/fd/${entry}`);
      if (target === dbPath || target.startsWith(`${dbPath}-`)) {
        count += 1;
      }
    } catch {
      // Short-lived FDs (such as the readdir handle itself) can close mid-scan.
    }
  }
  return count;
}

async function holdExclusiveStoreLock(url: string): Promise<{ exit: Promise<void> }> {
  const child = spawn(
    process.execPath,
    [
      "--input-type=module",
      "-e",
      `import { createClient } from "@libsql/client";
       const db = createClient({ url: process.env.LOCK_URL });
       await db.execute("BEGIN EXCLUSIVE");
       await db.execute("PRAGMA user_version = 1");
       process.stdout.write("LOCKED\\n");
       await new Promise((resolve) => setTimeout(resolve, 750));
       await db.execute("ROLLBACK");
       db.close();`,
    ],
    {
      cwd: gatewayRoot,
      env: { ...process.env, LOCK_URL: url },
      stdio: ["ignore", "pipe", "pipe"],
    },
  );
  let stderr = "";
  child.stderr.setEncoding("utf8");
  child.stderr.on("data", (chunk: string) => {
    stderr += chunk;
  });
  const exit = new Promise<void>((resolve, reject) => {
    child.once("error", reject);
    child.once("exit", (code, signal) => {
      if (code === 0) resolve();
      else reject(new Error(`SQLite lock owner exited ${code ?? signal}: ${stderr}`));
    });
  });
  await new Promise<void>((resolve, reject) => {
    let stdout = "";
    child.stdout.setEncoding("utf8");
    child.stdout.on("data", (chunk: string) => {
      stdout += chunk;
      if (stdout.includes("LOCKED\n")) resolve();
    });
    void exit.catch(reject);
  });
  return { exit };
}

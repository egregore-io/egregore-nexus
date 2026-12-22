// @vitest-environment node
/**
 * T-1868 Path A real-adapter parity, restart, DM/topic, pagination & CutoverDrainFence gate
 * for `gateway/src/server/hooks/`.
 *
 * Runs exclusively through `createPluginDbClientAdapter(pluginDb, { maxRows: 5 })` over a real
 * Unix-socket daemon IPC stub backed ONLY by production `GATEWAY_DURABLE_SCHEMA_STATEMENTS` +
 * `GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS` + thread-only `core_shared_thread_messages_v1`
 * (zero `migrateGatewayStore`, zero `bus_messages`, zero legacy `hook_*`/`processing_*`/
 * `projection_*` tables). Enforces real daemon `plugin.db.*` rules:
 *   1. `plugin.db.query` forbids `PRAGMA` and strictly caps returned rows to `maxRows: 5`.
 *   2. `plugin.db.execute` / `plugin.db.batch` forbid `PRAGMA` and permit writes ONLY to
 *      `gateway_*` tables.
 *   3. `PluginDbClientAdapter` transactions reject any `SELECT` after uncommitted writes.
 */

import { linkSync, mkdirSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import type { Client } from "@libsql/client";
import { afterEach, describe, expect, it } from "vitest";

import type { HookExecutedBy } from "@shared/types";
import type { CanonicalProjectionEvent } from "../projection/apply";
import { HotCacheStore } from "../recording/hotCacheSqlite";
import { CutoverDrainFence } from "../store/cutoverDrainFence";
import { GATEWAY_DURABLE_SCHEMA_STATEMENTS } from "../store/durableSchema";
import { GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS } from "../store/durableExtendedSchema";
import { acquireLegacyConsumerOwnership, resolveLegacyOwnerLockPath } from "../store/legacyConsumerFence";
import { GatewayPluginDbClient } from "../store/pluginDbClient";
import {
  createPluginDbClientAdapter,
  DEFAULT_PLUGIN_OWNER_LOCK_FILENAME,
  getPluginDbAdapterMetadata,
  isPluginDbClientAdapter,
} from "../store/pluginDbClientAdapter";
import { enqueueAfterCommitObligation, listAfterCommitObligations } from "../store/repos/afterCommitObligations";
import { AfterReceiptProcessor } from "./afterReceipt";
import { ProcessingAdapterError } from "./processingAdapter";
import { ProcessingService } from "./processingService";
import type { ProcessingDefinition } from "./processingTypes";
import { createGatewayHookService } from "./service";
import { HookAuditStore } from "./store";

const WRITE_TARGET_RE = /^\s*(?:insert\s+(?:or\s+\w+\s+)?into|update(?:\s+or\s+\w+)?|delete\s+from)\s+["'`]?([A-Za-z_][A-Za-z0-9_]*)["'`]?/i;

interface StrictPluginDbDaemon {
  readonly nexusHome: string;
  readonly db: DatabaseSync;
  readonly client: Client;
  readonly close: () => Promise<void>;
}

async function startStrictPluginDbDaemon(maxRows = 5): Promise<StrictPluginDbDaemon> {
  const dir = mkdtempSync(path.join(os.tmpdir(), "gw-hooks-adapter-"));
  const sockPath = path.join(dir, "daemon-ipc.sock");
  const db = new DatabaseSync(":memory:");

  // Production durable Gateway schema ONLY (no migrateGatewayStore, no legacy tables).
  for (const sql of GATEWAY_DURABLE_SCHEMA_STATEMENTS) db.exec(sql);
  for (const sql of GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS) db.exec(sql);

  // Declared Core read-only shared views; core_shared_thread_messages_v1 strictly holds kind='thread' ONLY.
  db.exec(`
    CREATE TABLE core_shared_thread_messages_v1 (
      message_id TEXT PRIMARY KEY,
      kind TEXT NOT NULL CHECK(kind = 'thread'),
      from_name TEXT,
      from_agent_id TEXT,
      to_name TEXT,
      to_agent_id TEXT,
      thread_id TEXT NOT NULL,
      topic TEXT,
      summary TEXT,
      body TEXT NOT NULL,
      provenance_json TEXT NOT NULL DEFAULT '{}',
      created_at BIGINT NOT NULL,
      metadata_json TEXT NOT NULL DEFAULT '{}',
      mention_json TEXT NOT NULL DEFAULT '[]',
      project TEXT
    );
    CREATE TABLE identities_directory_v1 (
      agent_id TEXT PRIMARY KEY,
      name TEXT,
      tier TEXT,
      status TEXT,
      active_session_id TEXT,
      updated_at BIGINT
    );
    CREATE TABLE core_shared_sessions_v1 (
      session_id TEXT PRIMARY KEY,
      agent_id TEXT,
      project TEXT,
      name TEXT,
      harness TEXT,
      cwd TEXT,
      presence TEXT,
      active BIGINT,
      started_at BIGINT,
      stopped_at BIGINT
    );
    CREATE TABLE core_shared_runtime_status_v1 (
      runtime_id TEXT PRIMARY KEY,
      session_id TEXT,
      agent_id TEXT,
      harness TEXT,
      mode TEXT,
      backend TEXT,
      status TEXT,
      started_at BIGINT,
      updated_at BIGINT,
      account_ref TEXT,
      model_report_revision BIGINT,
      supervision_revision BIGINT
    );
  `);

  const assertWriteAllowed = (sql: string) => {
    if (/^\s*pragma\b/i.test(sql)) {
      throw new Error("plugin.db forbids PRAGMA statements");
    }
    const m = WRITE_TARGET_RE.exec(sql);
    if (!m) {
      throw new Error(`plugin.db write requires INSERT/UPDATE/DELETE, got: ${sql.slice(0, 60)}`);
    }
    const table = m[1]!;
    if (!table.startsWith("gateway_")) {
      throw new Error(`plugin.db write denied for non-gateway table: ${table}`);
    }
  };

  const server = net.createServer((socket) => {
    let buffer = Buffer.alloc(0);
    socket.on("data", (chunk) => {
      buffer = Buffer.concat([buffer, chunk]);
      while (buffer.length >= 4) {
        const len = buffer.readUInt32BE(0);
        if (buffer.length < 4 + len) break;
        const req = JSON.parse(buffer.subarray(4, 4 + len).toString("utf8")) as {
          requestId: string;
          call: { method: string; params: Record<string, unknown> };
        };
        buffer = buffer.subarray(4 + len);

        let reply: Record<string, unknown>;
        try {
          const { method, params } = req.call;
          if (method === "plugin.db.batch") {
            const stmts = params.statements as Array<{ sql: string; params?: unknown[] }>;
            const changes: number[] = [];
            db.exec("BEGIN IMMEDIATE");
            try {
              for (const s of stmts) {
                assertWriteAllowed(s.sql);
                const res = db.prepare(s.sql).run(...((s.params ?? []) as never[]));
                changes.push(Number(res.changes ?? 0));
              }
              db.exec("COMMIT");
            } catch (batchErr) {
              db.exec("ROLLBACK");
              throw batchErr;
            }
            reply = {
              result: {
                totalChanges: changes.reduce((a, b) => a + b, 0),
                statementChanges: changes,
                elapsedMs: 1,
              },
            };
          } else if (method === "plugin.db.execute") {
            const sql = String(params.sql);
            assertWriteAllowed(sql);
            const res = db.prepare(sql).run(...((params.params ?? []) as never[]));
            const ch = Number(res.changes ?? 0);
            reply = { result: { totalChanges: ch, statementChanges: [ch], elapsedMs: 1 } };
          } else if (method === "plugin.db.query") {
            const sql = String(params.sql);
            if (!/^\s*(?:select|with)\b/i.test(sql)) {
              throw new Error(`plugin.db.query forbids non-SELECT statement: ${sql.slice(0, 60)}`);
            }
            const rawRows = db
              .prepare(sql)
              .all(...((params.params ?? []) as never[])) as Array<Record<string, unknown>>;
            const effectiveCap = Math.min(
              maxRows,
              typeof params.maxRows === "number" && params.maxRows > 0 ? params.maxRows : maxRows,
            );
            const truncated = rawRows.length > effectiveCap;
            const capped = truncated ? rawRows.slice(0, effectiveCap) : rawRows;
            const columns = capped.length > 0 ? Object.keys(capped[0]!) : [];
            const rows = capped.map((r) => columns.map((c) => r[c]));
            reply = { result: { columns, rows, truncated } };
          } else {
            reply = { error: { code: -32601, message: "method not found" } };
          }
        } catch (err) {
          reply = { error: { code: -32000, message: err instanceof Error ? err.message : String(err) } };
        }

        const respBuf = Buffer.from(
          JSON.stringify({ version: 1, requestId: req.requestId, ...reply }),
          "utf8",
        );
        const frame = Buffer.alloc(4 + respBuf.length);
        frame.writeUInt32BE(respBuf.length, 0);
        respBuf.copy(frame, 4);
        socket.end(frame);
      }
    });
  });

  await new Promise<void>((resolve) => server.listen(sockPath, resolve));
  writeFileSync(
    path.join(dir, "daemon-ipc-endpoint.json"),
    JSON.stringify({ version: 1, path: sockPath, token: "ipc-hooks-test" }),
    { mode: 0o600 },
  );

  const pluginDb = new GatewayPluginDbClient({
    nexusHome: dir,
    pluginToken: "nx_plg_hooks_adapter_test_token_000001",
  });
  const client = createPluginDbClientAdapter(pluginDb, { maxRows });
  expect(isPluginDbClientAdapter(client)).toBe(true);

  return {
    nexusHome: dir,
    db,
    client,
    close: async () => {
      client.close();
      await new Promise<void>((resolve) => server.close(() => resolve()));
      db.close();
      rmSync(dir, { recursive: true, force: true });
    },
  };
}

function makeExecutedBy(invocationId: string, hookId: string): HookExecutedBy {
  return {
    hookId,
    entrypoint: "main",
    runtime: "node",
    artifactDigest: "sha256:artifact",
    invocationId,
    outcome: "success",
    attestation: { algorithm: "ed25519", signature: `sig:${invocationId}` },
  };
}

function makeMessageEvent(
  messageId: string,
  seq: number,
  target: { kind: "thread"; thread: string } | { kind: "dm"; to: string } | { kind: "topic"; topic: string },
  metadata: Record<string, unknown>,
): CanonicalProjectionEvent {
  const occurredAt = 1_766_300_000_000 + seq * 10;
  const scopePayload =
    target.kind === "thread"
      ? { scope: "thread", threadId: target.thread, threadName: target.thread }
      : target.kind === "dm"
        ? { scope: "dm", toName: target.to }
        : { scope: "topic", topic: target.topic };
  return {
    version: 1,
    eventId: `ev_${messageId}`,
    daemonEpoch: "epoch_hooks_adapter",
    seq,
    kind: "message.accepted",
    occurredAt,
    payload: {
      messageId,
      fromName: "alice",
      fromAgentId: "a_alice",
      ...scopePayload,
      body: `body:${messageId}`,
      mention: [],
      metadata,
      createdAt: occurredAt,
    },
  };
}

function makeProcessingRequest(id: string, lane = "s_1") {
  return {
    protocol: "nexus.processing/v1" as const,
    requestId: `req_${id}`,
    invocationId: id,
    generation: "gen_hooks_adapter",
    event: "agent.output" as const,
    binding: { agentId: "a_1", runtimeId: "rt_distinct_1", sessionId: lane },
    document: { kind: "text" as const, data: { text: `payload:${id}` } },
  };
}

function makeProcessingFinish(prepared: any) {
  return {
    protocol: prepared.protocol,
    requestId: `finish_${prepared.invocationId}`,
    invocationId: prepared.invocationId,
    generation: prepared.generation,
    binding: prepared.binding,
    preparedDigest: prepared.preparedDigest,
    core: { kind: "stored" as const, receipt: { messageId: prepared.invocationId, committed: true } },
  };
}

describe("hooks/ real PluginDbClientAdapter parity, restart, DM/topic, pagination & CutoverDrainFence", () => {
  const closers: Array<() => Promise<void>> = [];

  afterEach(async () => {
    while (closers.length > 0) await closers.pop()!();
  });

  it("handles thread, DM, and topic after_receipt + gateway_after_commit_obligations retry across restart over strict PluginDbClientAdapter", async () => {
    const fixture = await startStrictPluginDbDaemon(5);
    closers.push(fixture.close);

    // Seed ONLY the thread message into thread-only core_shared_thread_messages_v1.
    // DM and topic messages are NOT in core_shared_thread_messages_v1 and must preserve
    // their originalMessage.metadata (including prior executedBy) without touching bus_messages.
    fixture.db
      .prepare(
        `INSERT INTO core_shared_thread_messages_v1
          (message_id, kind, from_name, thread_id, body, created_at, metadata_json)
         VALUES (?, 'thread', 'alice', 't_main', 'hello thread', 1000, ?)`,
      )
      .run(
        "m_thread_1",
        JSON.stringify({
          threadSeed: "from-core-view",
          _nexus: { hooks: { executedBy: [makeExecutedBy("hi_before_thread", "pre")] } },
        }),
      );

    const threadEv = makeMessageEvent("m_thread_1", 1, { kind: "thread", thread: "t_main" }, { threadSeed: "from-event" });
    const dmEv = makeMessageEvent("m_dm_1", 2, { kind: "dm", to: "bravo" }, {
      dmSeed: "preserved-dm",
      _nexus: { hooks: { executedBy: [makeExecutedBy("hi_before_dm", "pre")] } },
    });
    const topicEv = makeMessageEvent("m_topic_1", 3, { kind: "topic", topic: "alerts" }, {
      topicSeed: "preserved-topic",
      _nexus: { hooks: { executedBy: [makeExecutedBy("hi_before_topic", "pre")] } },
    });

    // Enqueue durable gateway_after_commit_obligations (simulating projection/apply.ts).
    for (const [ev, messageId] of [
      [threadEv, "m_thread_1"],
      [dmEv, "m_dm_1"],
      [topicEv, "m_topic_1"],
    ] as const) {
      await enqueueAfterCommitObligation(fixture.client, ev, messageId, ev.occurredAt);
    }

    // Boot #1: daemon merge fails once -> obligations stay unsettled and receipts sit in merge_pending.
    let failMerge = true;
    const mergedByMessage = new Map<string, Record<string, unknown>>();
    const makeProcessor = () =>
      new AfterReceiptProcessor(fixture.client, {
        execute: async (req) => ({
          invocationId: req.invocationId,
          metadata: { enriched: req.receipt.messageId },
          executedBy: [makeExecutedBy(`hi_after_${req.receipt.messageId}`, "after_enricher")],
        }),
        mergeDaemon: async (req) => {
          if (failMerge) throw new Error("transient daemon merge unavailable");
          mergedByMessage.set(req.messageId, req.metadata);
        },
        retryInitialDelayMs: 60_000,
      });

    const proc1 = makeProcessor();
    closers.push(() => proc1.close());
    await expect(proc1.accept(threadEv)).resolves.toBe("pending");
    await expect(proc1.accept(dmEv)).resolves.toBe("pending");
    await expect(proc1.accept(topicEv)).resolves.toBe("pending");
    await proc1.close();

    // Restart with fresh processor instance (Boot #2): merge succeeds and settles all 3 + obligations.
    failMerge = false;
    const proc2 = makeProcessor();
    closers.push(() => proc2.close());
    const completed = await proc2.retryPending();
    expect(completed).toBe(3);

    // Thread, DM, and topic all merged with BOTH prior executedBy and new after_receipt executedBy!
    for (const [id, priorInvId] of [
      ["m_thread_1", "hi_before_thread"],
      ["m_dm_1", "hi_before_dm"],
      ["m_topic_1", "hi_before_topic"],
    ] as const) {
      const patch = mergedByMessage.get(id);
      expect(patch).toBeDefined();
      expect(patch!.enriched).toBe(id);
      const executedBy = ((patch!._nexus as any)?.hooks?.executedBy ?? []) as Array<{ invocationId: string }>;
      expect(executedBy.map((e) => e.invocationId)).toEqual([priorInvId, `hi_after_${id}`]);
    }

    // All gateway_after_commit_obligations settled cleanly.
    const remainingObligations = await listAfterCommitObligations(fixture.client, {
      states: ["pending", "failed"],
      kind: "message.accepted",
    });
    expect(remainingObligations).toHaveLength(0);
    expect(proc2.status().status).toBe("ok");
    expect(proc2.status().pendingCount).toBe(0);
  });

  it("paginates pendingReceipts() and retryPending() across 12 receipts without truncation under maxRows=5", async () => {
    const fixture = await startStrictPluginDbDaemon(5);
    closers.push(fixture.close);

    const audit = new HookAuditStore(fixture.client);
    const total = 12;
    let allowMerge = false;
    const mergedIds = new Set<string>();

    const proc = new AfterReceiptProcessor(fixture.client, {
      execute: async (req) => ({
        invocationId: req.invocationId,
        metadata: { batchProcessed: true },
        executedBy: [],
      }),
      mergeDaemon: async (req) => {
        if (!allowMerge) throw new Error("hold merge");
        mergedIds.add(req.messageId);
      },
      retryInitialDelayMs: 60_000,
    });
    closers.push(() => proc.close());

    for (let i = 1; i <= total; i += 1) {
      const id = `m_page_${String(i).padStart(2, "0")}`;
      const ev = makeMessageEvent(id, i, { kind: "dm", to: "bravo" }, { seq: i });
      await expect(proc.accept(ev)).resolves.toBe("pending");
    }

    // With maxRows=5 enforced by the strict plugin.db.query stub, pendingReceipts() MUST
    // keyset-paginate all 12 rows (never silently truncating at 5).
    const allPending = await audit.pendingReceipts();
    expect(allPending).toHaveLength(total);
    expect(await audit.pendingReceiptCount()).toBe(total);

    // Now allow merge and run retryPending(): all 12 receipts settle across multiple pages.
    allowMerge = true;
    const settledCount = await proc.retryPending();
    expect(settledCount).toBe(total);
    expect(mergedIds.size).toBe(total);
    expect(await audit.pendingReceiptCount()).toBe(0);
    expect(proc.status().status).toBe("ok");
    expect(proc.status().pendingCount).toBe(0);
  });

  it("runs ProcessingService + ProcessingStore (no PRAGMA, no SELECT-after-write) with restart & real CutoverDrainFence rollback over PluginDbClientAdapter", async () => {
    const fixture = await startStrictPluginDbDaemon(5);
    closers.push(fixture.close);

    const ownerLockPath = path.join(fixture.nexusHome, "owner.sqlite");
    const ownershipUrl = `file:${ownerLockPath}`;
    const workerPath = path.join(fixture.nexusHome, "worker.cjs");
    writeFileSync(
      workerPath,
      `let n=0;require('node:readline').createInterface({input:process.stdin}).on('line',line=>{const r=JSON.parse(line);const {protocol,requestId,invocationId,generation}=r;r.document.data.text='adapter:'+ ++n;process.stdout.write(JSON.stringify({protocol,requestId,invocationId,generation,result:{action:'replace',document:r.document}})+'\\n');});`,
    );

    const target = { identity: "recorder", generation: "v1" };
    const definition: ProcessingDefinition = {
      generation: "gen_hooks_adapter",
      events: ["agent.output"],
      transform: { command: [process.execPath, workerPath], generation: "gen_hooks_adapter" },
      optional: target,
    };

    // Symlink ownerLockPath must still be rejected fail-closed even without PRAGMA database_list.
    const symlinkTarget = path.join(fixture.nexusHome, "real.db");
    const symlinkOwner = path.join(fixture.nexusHome, "symlink-owner.db");
    writeFileSync(symlinkTarget, "");
    symlinkSync(symlinkTarget, symlinkOwner);
    const svcSymlink = new ProcessingService({
      db: fixture.client,
      ownershipUrl: `file:${symlinkOwner}`,
      definitions: [definition],
    });
    closers.push(() => svcSymlink.close());
    await expect(svcSymlink.start()).rejects.toBeInstanceOf(ProcessingAdapterError);

    // Normal start, admit + prepare + finish (with optional handoff) across 7 jobs (> maxRows=5)
    // proving zero PRAGMA calls, zero SELECT-after-write tx violations, and paginated readTable.
    const deliveredHandoffs: string[] = [];
    const svc1 = new ProcessingService({
      db: fixture.client,
      ownershipUrl,
      definitions: [definition],
      optionalExecutors: [
        {
          destination: target,
          execute: async (payload) => {
            deliveredHandoffs.push(payload.invocationId);
          },
          close: async () => {},
        },
      ],
    });
    closers.push(() => svc1.close());
    await svc1.start();

    const preparedList = [];
    for (let i = 1; i <= 7; i += 1) {
      const prepared = await svc1.prepareJob(makeProcessingRequest(`work_${i}`, `s_${i}`));
      expect(prepared.resolution.document.data.text).toBe(`adapter:${i}`);
      preparedList.push(prepared);
    }

    // Finish job 1 with optional handoff (exercises both gateway_processing_handoffs INSERT and
    // gateway_processing_jobs UPDATE inside a single PluginDbClientAdapter transaction!).
    const outcome1 = await svc1.finishJob(makeProcessingFinish(preparedList[0]!));
    expect(outcome1.kind).toBe("accepted");
    await expect.poll(() => deliveredHandoffs).toContain("work_1");

    // Release jobs 1..7 on clean shutdown, verify restart recovery via ProcessingService + CutoverDrainFence.
    await svc1.releaseCoreWork({
      invocationId: "work_1",
      generation: "gen_hooks_adapter",
      preparedDigest: preparedList[0]!.preparedDigest,
    });
    await svc1.close();

    // Real CutoverDrainFence acquires generation 1 and fences ownerLockPath -> ProcessingService MUST refuse restart!
    const fence1 = CutoverDrainFence.acquire({
      ownerLockPath,
      stateDbPaths: [],
      drainDeadlineMs: 10_000,
      nowMs: () => 1_766_300_100_000,
    });
    fence1.transitionPhase("fenced");
    fence1.release();

    const svcFenced = new ProcessingService({
      db: fixture.client,
      ownershipUrl,
      definitions: [definition],
    });
    closers.push(() => svcFenced.close());
    await expect(svcFenced.start()).rejects.toBeInstanceOf(ProcessingAdapterError);
    await svcFenced.close();

    // Explicit rollback on real CutoverDrainFence -> ProcessingService restarts and sees all 6 remaining jobs (> maxRows=5)!
    const fence2 = CutoverDrainFence.acquire({
      ownerLockPath,
      stateDbPaths: [],
      nowMs: () => 1_766_300_200_000,
    });
    fence2.transitionPhase("rolled_back");
    fence2.release();

    const svc2 = new ProcessingService({
      db: fixture.client,
      ownershipUrl,
      definitions: [definition],
    });
    closers.push(() => svc2.close());
    await svc2.start();
    const st = await svc2.status();
    expect(st.jobs).toHaveLength(6);
    expect(st.jobs.map((j) => j.request.invocationId)).toEqual([
      "work_2",
      "work_3",
      "work_4",
      "work_5",
      "work_6",
      "work_7",
    ]);
  });

  it("enforces default dedicated owner lock, CutoverDrainFence, and state-DB path/hardlink inode alias checks over PluginDbClientAdapter (and wrapped projectionRawClient)", async () => {
    const fixture = await startStrictPluginDbDaemon(5);
    closers.push(fixture.close);

    // Seed real state DB files inside nexusHome plus a hardlink alias to nexus.db.
    const nexusDbPath = path.join(fixture.nexusHome, "nexus.db");
    const transportDbPath = path.join(fixture.nexusHome, "transport.db");
    const gatewayDir = path.join(fixture.nexusHome, "gateway");
    mkdirSync(gatewayDir, { recursive: true });
    const streamDbPath = path.join(gatewayDir, "stream.db");
    const hardlinkToNexus = path.join(fixture.nexusHome, "hardlink-to-nexus.sqlite");
    writeFileSync(nexusDbPath, "");
    writeFileSync(transportDbPath, "");
    writeFileSync(streamDbPath, "");
    linkSync(nexusDbPath, hardlinkToNexus);

    const expectedDefaultLock = path.join(gatewayDir, DEFAULT_PLUGIN_OWNER_LOCK_FILENAME);
    const wrappedClient = {
      [Symbol.for("nexus.gateway.projectionRawClient")]: fixture.client,
    } as unknown as Client;
    expect(getPluginDbAdapterMetadata(wrappedClient)?.defaultOwnerLockPath).toBe(expectedDefaultLock);
    expect(await resolveLegacyOwnerLockPath({ db: wrappedClient, env: {} })).toMatchObject({
      lockPath: expectedDefaultLock,
    });

    // 1. Path & hardlink/inode aliases MUST be refused by BOTH legacyConsumerFence AND ProcessingService!
    for (const badPath of [nexusDbPath, transportDbPath, streamDbPath, hardlinkToNexus]) {
      await expect(
        acquireLegacyConsumerOwnership({ db: fixture.client, ownerLockPath: badPath, env: {} }),
      ).rejects.toMatchObject({
        name: "LegacyConsumerFenceError",
        code: "invalid_owner_lock_path",
      });

      const badSvc = new ProcessingService({
        db: fixture.client,
        ownershipUrl: `file:${badPath}`,
        definitions: [
          {
            generation: "gen_alias",
            events: ["agent.output"],
            optional: { identity: "recorder", generation: "v1" },
          },
        ],
      });
      closers.push(() => badSvc.close());
      await expect(badSvc.start()).rejects.toBeInstanceOf(ProcessingAdapterError);
      await badSvc.close();
    }

    // 2. Default lock (NO explicit ownerLockPath passed): GatewayHookService acquires
    //    `<nexusHome>/gateway/gateway-processing-owner.sqlite3`, and CutoverDrainFence on that
    //    exact default path blocks GatewayHookService startup until rolled_back!
    const svcDefault = await createGatewayHookService({
      db: fixture.client,
      nexusHome: fixture.nexusHome,
      mergeDaemon: async () => {},
    });
    closers.push(() => svcDefault.close());
    await svcDefault.start();
    expect(svcDefault.status().status).toBe("ok");
    await svcDefault.close();

    const fenceDefault = CutoverDrainFence.acquire({
      ownerLockPath: expectedDefaultLock,
      stateDbPaths: [nexusDbPath, transportDbPath, streamDbPath],
      drainDeadlineMs: 10_000,
      nowMs: () => 1_766_300_300_000,
    });
    fenceDefault.transitionPhase("fenced");
    fenceDefault.release();

    await expect(
      createGatewayHookService({
        db: fixture.client,
        nexusHome: fixture.nexusHome,
        mergeDaemon: async () => {},
      }),
    ).rejects.toMatchObject({
      name: "LegacyConsumerFenceError",
      code: "cutover_fenced",
    });

    const fenceRollback = CutoverDrainFence.acquire({
      ownerLockPath: expectedDefaultLock,
      stateDbPaths: [nexusDbPath, transportDbPath, streamDbPath],
      nowMs: () => 1_766_300_400_000,
    });
    fenceRollback.transitionPhase("rolled_back");
    fenceRollback.release();

    const svcRolledBack = await createGatewayHookService({
      db: fixture.client,
      nexusHome: fixture.nexusHome,
      mergeDaemon: async () => {},
    });
    closers.push(() => svcRolledBack.close());
    await svcRolledBack.start();
    expect(svcRolledBack.status().status).toBe("ok");
  });

  it("durably claims after_receipt BEFORE returning when HotCache is enabled: rejects failed claim without deleting obligation, and survives HotCache roll-off before execution", async () => {
    const fixture = await startStrictPluginDbDaemon(5);
    closers.push(fixture.close);

    // Part A: Inject SQLITE_FULL on gateway_hook_receipt_completion claim -> accept() MUST reject
    // so consumer.ts never deletes gateway_after_commit_obligations.
    const failingEv = makeMessageEvent("m_hc_fail", 10, { kind: "dm", to: "bravo" }, { orig: "fail" });
    await enqueueAfterCommitObligation(fixture.client, failingEv, "m_hc_fail", failingEv.occurredAt);

    let failClaim = true;
    const faultDb: Client = Object.assign(Object.create(fixture.client), {
      execute: async (stmt: any, args?: any) => {
        const sql = typeof stmt === "string" ? stmt : String(stmt?.sql ?? "");
        if (failClaim && /insert\s+into\s+gateway_hook_receipt_completion/i.test(sql)) {
          throw Object.assign(new Error("database or disk is full"), { code: "SQLITE_FULL" });
        }
        return fixture.client.execute(stmt, args);
      },
      [Symbol.for("nexus.gateway.projectionRawClient")]: fixture.client,
    });

    const hotCacheA = new HotCacheStore({ inMemory: true });
    closers.push(() => hotCacheA.close());
    const procA = new AfterReceiptProcessor(faultDb, {
      hotCache: hotCacheA,
      execute: async (req) => ({ invocationId: req.invocationId, metadata: {}, executedBy: [] }),
      mergeDaemon: async () => {},
      retryInitialDelayMs: 60_000,
    });
    closers.push(() => procA.close());
    await procA.start();

    await expect(procA.accept(failingEv)).rejects.toThrow(/disk is full/i);
    // Obligation MUST still exist in gateway_after_commit_obligations!
    const obligationsAfterFail = await listAfterCommitObligations(fixture.client, {
      states: ["pending", "failed"],
      kind: "message.accepted",
    });
    expect(obligationsAfterFail.map((o) => o.messageId)).toContain("m_hc_fail");
    failClaim = false;
    await procA.close();

    // Part B: Normal HotCache-enabled accept() durably persists evaluation + receipt BEFORE
    // returning "pending"; simulate volatile HotCache loss/close before hook execution and verify
    // fresh processor recovers and completes the receipt via retryPending() with zero loss!
    const rolloffEv = makeMessageEvent("m_hc_rolloff", 11, { kind: "dm", to: "carol" }, {
      orig: "rolloff",
      _nexus: { hooks: { executedBy: [makeExecutedBy("hi_pre_hc", "pre")] } },
    });
    await enqueueAfterCommitObligation(fixture.client, rolloffEv, "m_hc_rolloff", rolloffEv.occurredAt);

    const hotCacheB = new HotCacheStore({ inMemory: true });
    // Hold hook execution in procB until we close procB/hotCacheB, simulating cache roll-off / crash
    // before the HotCache consumer completes execution.
    let blockExec = true;
    let releaseExec!: () => void;
    const execGate = new Promise<void>((r) => { releaseExec = r; });
    const procB = new AfterReceiptProcessor(fixture.client, {
      hotCache: hotCacheB,
      execute: async (req) => {
        if (blockExec) {
          await execGate;
          throw new Error("process crashed before hotcache consumer finished");
        }
        return {
          invocationId: req.invocationId,
          metadata: { recoveredFromDurableClaim: true },
          executedBy: [makeExecutedBy("hi_after_hc", "after")],
        };
      },
      mergeDaemon: async () => {
        throw new Error("should not merge during crashed boot");
      },
      retryInitialDelayMs: 60_000,
    });
    await procB.start();

    // accept() returns "pending" ONLY AFTER durable claim exists in nexus.db!
    await expect(procB.accept(rolloffEv)).resolves.toBe("pending");
    const audit = new HookAuditStore(fixture.client);
    expect(await audit.evaluation("m_hc_rolloff", "after_receipt")).toBeDefined();
    expect(await audit.receipt("m_hc_rolloff")).toBeDefined();

    // Crash/drop HotCache before execution finishes.
    releaseExec();
    await procB.close();
    await hotCacheB.close();

    // Boot #2 without HotCache: retryPending() recovers BOTH m_hc_fail (via durable obligation)
    // AND m_hc_rolloff (via durable evaluation + receipt claim) with zero lost receipts!
    const merged = new Map<string, Record<string, unknown>>();
    const procC = new AfterReceiptProcessor(fixture.client, {
      execute: async (req) => ({
        invocationId: req.invocationId,
        metadata: { recovered: req.receipt.messageId },
        executedBy: [makeExecutedBy(`hi_rec_${req.receipt.messageId}`, "after")],
      }),
      mergeDaemon: async (req) => {
        merged.set(req.messageId, req.metadata);
      },
      retryInitialDelayMs: 60_000,
    });
    closers.push(() => procC.close());
    const recovered = await procC.retryPending();
    expect(recovered).toBe(2);
    expect(merged.get("m_hc_fail")?.recovered).toBe("m_hc_fail");
    expect(merged.get("m_hc_rolloff")?.recovered).toBe("m_hc_rolloff");
    expect(await audit.pendingReceiptCount()).toBe(0);
    expect(
      await listAfterCommitObligations(fixture.client, {
        states: ["pending", "failed"],
        kind: "message.accepted",
      }),
    ).toHaveLength(0);
  });
});

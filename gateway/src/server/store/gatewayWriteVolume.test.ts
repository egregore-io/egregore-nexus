// @vitest-environment node
import { createClient, type Client } from "@libsql/client";
import { describe, expect, it, vi } from "vitest";

import { AfterReceiptProcessor } from "@server/hooks/afterReceipt";
import {
  mintCredential,
  revokeCredential,
  TOUCH_CREDENTIAL_THROTTLE_MS,
  touchCredential,
  verifyCredential,
} from "@server/identity/credentials";
import { type CanonicalProjectionEvent } from "@server/projection/apply";
import { GatewayProjectionConsumer } from "@server/projection/consumer";
import { GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS } from "@server/store/durableExtendedSchema";
import { GATEWAY_DURABLE_SCHEMA_STATEMENTS } from "@server/store/durableSchema";
import type { GatewayPluginDbClient, PluginSqlStatement } from "@server/store/pluginDbClient";
import { createPluginDbClientAdapter } from "@server/store/pluginDbClientAdapter";

interface OpCounts {
  query: number;
  execute: number;
  batch: number;
}

async function createCountingAdapter() {
  const backing: Client = createClient({ url: ":memory:" });
  for (const stmt of [
    ...GATEWAY_DURABLE_SCHEMA_STATEMENTS,
    ...GATEWAY_EXTENDED_DURABLE_SCHEMA_STATEMENTS,
  ]) {
    await backing.execute(stmt);
  }
  await backing.execute(`
    CREATE TABLE IF NOT EXISTS core_shared_thread_messages_v1 (
      message_id TEXT PRIMARY KEY,
      metadata_json TEXT
    )
  `);
  await backing.execute(`
    CREATE TABLE IF NOT EXISTS core_shared_delivery_v1 (
      message_id TEXT,
      recipient_agent_id TEXT,
      state TEXT,
      error_json TEXT,
      attempt INTEGER,
      updated_at INTEGER
    )
  `);

  const counts: OpCounts = { query: 0, execute: 0, batch: 0 };

  const pluginDb = {
    query: async (sql: string, params: unknown[] = []) => {
      counts.query += 1;
      const rs = await backing.execute({
        sql,
        args: params as Parameters<Client["execute"]>[0] extends { args?: infer A } ? A : never,
      });
      const columns = [...rs.columns];
      return {
        columns,
        rows: rs.rows.map((r) => columns.map((c) => r[c] ?? null)),
        truncated: false,
      };
    },
    execute: async (sql: string, params: unknown[] = []) => {
      counts.execute += 1;
      const rs = await backing.execute({
        sql,
        args: params as Parameters<Client["execute"]>[0] extends { args?: infer A } ? A : never,
      });
      return { totalChanges: Number(rs.rowsAffected) };
    },
    batch: async (statements: PluginSqlStatement[]) => {
      counts.batch += 1;
      const results = await backing.batch(
        statements.map((s) => ({
          sql: s.sql,
          args: (s.params ?? []) as Parameters<Client["execute"]>[0] extends { args?: infer A }
            ? A
            : never,
        })),
        "write",
      );
      return { statementChanges: results.map((r) => Number(r.rowsAffected)) };
    },
  } as unknown as GatewayPluginDbClient;

  const db = createPluginDbClientAdapter(pluginDb);
  const resetCounts = () => {
    counts.query = 0;
    counts.execute = 0;
    counts.batch = 0;
  };
  return { backing, db, counts, resetCounts };
}

function makeMessageAccepted(seq: number, messageId: string): CanonicalProjectionEvent {
  return {
    version: 1,
    eventId: `ev_msg_${seq}`,
    daemonEpoch: "epoch_1",
    seq,
    occurredAt: 1_000_000 + seq * 100,
    kind: "message.accepted",
    payload: {
      messageId,
      scope: "dm",
      fromName: "alice",
      toName: "bob",
      body: `hello ${seq}`,
      createdAt: 1_000_000 + seq * 100,
    },
  };
}

describe("Gateway store write-volume relief", () => {
  it("short-circuits after_receipt when zero hooks are registered and cuts per-message DB calls", async () => {
    const N = 10;

    // 1. Baseline (without hasEnabledHooks short-circuit — previous behavior).
    const before = await createCountingAdapter();
    try {
      const beforeProcessor = new AfterReceiptProcessor(before.db, {
        execute: async (req) => ({ invocationId: req.invocationId, metadata: {}, executedBy: [] }),
        mergeDaemon: async () => undefined,
      });
      const beforeConsumer = new GatewayProjectionConsumer(
        before.db,
        { ack: async () => undefined },
        {
          afterCommit: async (ev, result) => {
            if (result === "applied" && ev.kind === "message.accepted") {
              await beforeProcessor.accept(ev);
            }
          },
        },
      );
      before.resetCounts();
      for (let i = 1; i <= N; i += 1) {
        await beforeConsumer.handleFrame({
          t: "projection",
          event: makeMessageAccepted(i, `m_before_${i}`),
        });
      }
      await beforeProcessor.settled();
      const beforeCounts = { ...before.counts };

      // 2. After (with zero-hooks short-circuit wired through projection + AfterReceiptProcessor).
      const after = await createCountingAdapter();
      try {
        const afterMerge = vi.fn(async () => undefined);
        const afterExec = vi.fn(async (req: { invocationId: string }) => ({
          invocationId: req.invocationId,
          metadata: {},
          executedBy: [],
        }));
        const afterProcessor = new AfterReceiptProcessor(after.db, {
          execute: afterExec,
          mergeDaemon: afterMerge,
          hasEnabledHooks: () => false,
        });
        const afterConsumer = new GatewayProjectionConsumer(
          after.db,
          { ack: async () => undefined },
          {
            shouldRecordAfterCommitObligation: () => false,
            afterCommit: async (ev, result, ctx) => {
              if (result === "applied" && ev.kind === "message.accepted") {
                await afterProcessor.accept(ev, {
                  obligationRecorded: ctx.afterCommitObligationRecorded,
                });
              }
            },
          },
        );
        after.resetCounts();
        for (let i = 1; i <= N; i += 1) {
          await afterConsumer.handleFrame({
            t: "projection",
            event: makeMessageAccepted(i, `m_after_${i}`),
          });
        }
        await afterProcessor.settled();
        const afterCounts = { ...after.counts };

        console.log(
          `[gatewayWriteVolume] per message.accepted (${N} msgs): ` +
            `BEFORE query=${(beforeCounts.query / N).toFixed(1)} execute=${(beforeCounts.execute / N).toFixed(1)} batch=${(beforeCounts.batch / N).toFixed(1)} | ` +
            `AFTER query=${(afterCounts.query / N).toFixed(1)} execute=${(afterCounts.execute / N).toFixed(1)} batch=${(afterCounts.batch / N).toFixed(1)}`,
        );

        expect(afterExec).not.toHaveBeenCalled();
        expect(afterMerge).not.toHaveBeenCalled();
        expect(afterCounts.execute).toBe(0);
        expect(afterCounts.query).toBeLessThan(beforeCounts.query / 2);
        expect(beforeCounts.execute / N).toBeGreaterThanOrEqual(8);

        for (const table of [
          "gateway_after_commit_obligations",
          "gateway_hook_pipeline_evaluations",
          "gateway_hook_receipt_completion",
          "gateway_hook_receipt_merge_inflight",
        ]) {
          const res = await after.backing.execute(`SELECT COUNT(*) AS c FROM ${table}`);
          expect(Number(res.rows[0]?.c ?? -1), `expected 0 rows in ${table}`).toBe(0);
        }
        await afterProcessor.close();
      } finally {
        after.backing.close();
      }
      await beforeProcessor.close();
    } finally {
      before.backing.close();
    }
  });

  it("handles hook registered later (not owed prior messages), mid-message registration, and mid-message removal", async () => {
    const env = await createCountingAdapter();
    try {
      let hasHooks = false;
      const executedMessages: string[] = [];
      const mergedMessages: string[] = [];

      const processor = new AfterReceiptProcessor(env.db, {
        hasEnabledHooks: () => hasHooks,
        execute: async (req) => {
          executedMessages.push(req.receipt.messageId);
          return {
            invocationId: req.invocationId,
            metadata: { processedBy: "test-hook" },
            executedBy: [],
          };
        },
        mergeDaemon: async (req) => {
          mergedMessages.push(req.messageId);
        },
      });

      let flipBeforeAfterCommit: (() => void) | null = null;
      const consumer = new GatewayProjectionConsumer(
        env.db,
        { ack: async () => undefined },
        {
          shouldRecordAfterCommitObligation: () => hasHooks,
          afterCommit: async (ev, result, ctx) => {
            if (flipBeforeAfterCommit) {
              const fn = flipBeforeAfterCommit;
              flipBeforeAfterCommit = null;
              fn();
            }
            if (result === "applied" && ev.kind === "message.accepted") {
              await processor.accept(ev, {
                obligationRecorded: ctx.afterCommitObligationRecorded,
              });
            }
          },
        },
      );

      // Case 1: M1 accepted while zero hooks registered -> skipped, 0 rows.
      await consumer.handleFrame({ t: "projection", event: makeMessageAccepted(1, "m_prior") });
      await processor.settled();
      expect(executedMessages).toEqual([]);

      // Register hook LATER and trigger retryPending() -> hook must NOT be owed M1.
      hasHooks = true;
      await processor.retryPending();
      await processor.settled();
      expect(executedMessages).toEqual([]);

      // M2 accepted after hook registration -> fully processed & merged.
      await consumer.handleFrame({ t: "projection", event: makeMessageAccepted(2, "m_after_reg") });
      await processor.settled();
      expect(executedMessages).toEqual(["m_after_reg"]);
      expect(mergedMessages).toEqual(["m_after_reg"]);

      // Case 2: Hook registered MID-MESSAGE (false at projection commit, true before afterReceipt.accept).
      // Must be 100% admitted, executed, and merged (never half-processed).
      hasHooks = false;
      flipBeforeAfterCommit = () => {
        hasHooks = true;
      };
      await consumer.handleFrame({ t: "projection", event: makeMessageAccepted(3, "m_mid_reg") });
      await processor.settled();
      expect(executedMessages).toEqual(["m_after_reg", "m_mid_reg"]);
      expect(mergedMessages).toEqual(["m_after_reg", "m_mid_reg"]);
      const midRes = await env.backing.execute(
        "SELECT state FROM gateway_hook_receipt_completion WHERE message_id = 'm_mid_reg'",
      );
      expect(String(midRes.rows[0]?.state ?? "")).toBe("completed");

      // Case 3: Hook removed MID-MESSAGE (true at projection commit, false before afterReceipt.accept).
      // Obligation row must be cleanly settled (0 pending obligations left).
      hasHooks = true;
      flipBeforeAfterCommit = () => {
        hasHooks = false;
      };
      await consumer.handleFrame({ t: "projection", event: makeMessageAccepted(4, "m_mid_unreg") });
      await processor.settled();
      expect(executedMessages).toEqual(["m_after_reg", "m_mid_reg"]);
      const pendingRes = await env.backing.execute(
        "SELECT COUNT(*) AS c FROM gateway_after_commit_obligations WHERE state != 'settled'",
      );
      expect(Number(pendingRes.rows[0]?.c ?? -1)).toBe(0);

      await processor.close();
    } finally {
      env.backing.close();
    }
  });

  it("throttles touchCredential to at most once per 60s per credential without affecting lookup or revocation", async () => {
    const env = await createCountingAdapter();
    try {
      const minted = await mintCredential(env.db, {
        principalId: "owner:local",
        kind: "bearer",
        token: "sec_test_throttle_token",
        scopes: ["read", "operate"],
        now: 100_000,
      });

      env.resetCounts();
      const REQS = 20;
      for (let i = 0; i < REQS; i += 1) {
        const ts = 100_000 + i * 2_500; // 20 requests across 47.5s (< 60s)
        const found = await verifyCredential(env.db, minted.token, { now: ts, kind: "bearer" });
        expect(found?.credentialId).toBe(minted.credential.credentialId);
        await touchCredential(env.db, minted.credential.credentialId, ts);
      }

      console.log(
        `[gatewayWriteVolume] per HTTP auth (${REQS} reqs in 47.5s): ` +
          `query=${(env.counts.query / REQS).toFixed(2)} execute=${(env.counts.execute / REQS).toFixed(2)} (total writes=${env.counts.execute} vs ${REQS} before)`,
      );
      expect(env.counts.query).toBe(REQS);
      expect(env.counts.execute).toBe(1);

      // At >= 60s, the next touchCredential writes again.
      await touchCredential(
        env.db,
        minted.credential.credentialId,
        100_000 + TOUCH_CREDENTIAL_THROTTLE_MS,
      );
      expect(env.counts.execute).toBe(2);

      // Revocation works immediately regardless of last_used_at throttling.
      const revoked = await revokeCredential(env.db, minted.credential.credentialId, 160_500);
      expect(revoked).toBe(true);
      const afterRevoke = await verifyCredential(env.db, minted.token, {
        now: 160_501,
        kind: "bearer",
      });
      expect(afterRevoke).toBeNull();
    } finally {
      env.backing.close();
    }
  });
});

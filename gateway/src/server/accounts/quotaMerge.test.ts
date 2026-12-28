import { beforeEach, describe, expect, it, vi } from "vitest";
import {
  ModelEvidenceCapability,
  TelemetryAvailability,
  type RuntimeModelReport,
} from "@shared/types";
import { parseRuntimeModelReport } from "@server/projection/modelReport";
import type { AccountView, AccountsProviderPort } from "./provider";
import {
  USAGE_STALE_AFTER_MS,
  clearQuotaPersistCacheForTests,
  enrichAccountsWithObservedQuota,
  mergeRuntimeQuotaObservations,
  type RuntimeQuotaSource,
} from "./quotaMerge";

function makeAccount(overrides: Partial<AccountView> = {}): AccountView {
  return {
    id: "acc_01TESTCLAUDE",
    harness: "claude",
    label: "Claude default",
    profileMode: "host_default",
    expectedHandle: "owner@example.com",
    status: "active",
    signinHint: null,
    configVersion: 1,
    configDrifted: false,
    authRevision: 1,
    lastVerifiedAt: null,
    attachedIdentities: [],
    sameLoginAs: [],
    usage: { windows: [], observedAt: null, stale: false },
    ...overrides,
  };
}

function makeQuotaReport(opts: {
  observedAt: number;
  accountRef?: string;
  windows: Array<{
    windowId: string;
    usedPercent?: number;
    remainingPercent?: number;
    windowSeconds?: number;
    resetsAt?: number;
  }>;
}): RuntimeModelReport {
  return parseRuntimeModelReport({
    backend: "claude",
    observerActive: true,
    reportRevision: 1,
    configured: { status: "unknown", capability: ModelEvidenceCapability.Supported },
    turnSelected: { status: "unknown", capability: ModelEvidenceCapability.Supported },
    responseReported: { status: "unknown", capability: ModelEvidenceCapability.Supported },
    telemetry: {
      usage: { status: TelemetryAvailability.Unknown, capability: ModelEvidenceCapability.Supported },
      context: { status: TelemetryAvailability.Unknown, capability: ModelEvidenceCapability.Supported },
      quota: {
        status: TelemetryAvailability.Observed,
        capability: ModelEvidenceCapability.Supported,
        ...(opts.accountRef ? { accountRef: opts.accountRef } : {}),
        observation: {
          metadata: {
            nativeSessionId: "sess_1",
            source: "claude.statusline",
            observedAt: opts.observedAt,
          },
          providerId: "anthropic",
          windows: opts.windows.map((w) => ({
            units: "percent",
            ...w,
          })),
        },
      },
    },
  });
}

describe("quotaMerge", () => {
  beforeEach(() => {
    clearQuotaPersistCacheForTests();
  });

  it("preserves accountRef on telemetry.quota through parseRuntimeModelReport", () => {
    const parsed = makeQuotaReport({
      observedAt: 1_797_355_000_000,
      accountRef: "acc_01CLAUDE_EXACT",
      windows: [{ windowId: "five-hour", usedPercent: 35, windowSeconds: 18_000 }],
    });
    expect(parsed.telemetry?.quota.accountRef).toBe("acc_01CLAUDE_EXACT");
  });

  it("matches by exact accountRef even when multiple accounts share the same harness", () => {
    const now = 1_797_355_060_000;
    const accA = makeAccount({ id: "acc_CLAUDE_A", label: "Work" });
    const accB = makeAccount({ id: "acc_CLAUDE_B", label: "Personal" });
    const runtimes: RuntimeQuotaSource[] = [
      {
        agentId: "a_triage",
        harness: "claude",
        modelReport: makeQuotaReport({
          observedAt: now - 10_000,
          accountRef: "acc_CLAUDE_B",
          windows: [
            { windowId: "five-hour", usedPercent: 25, windowSeconds: 18_000, resetsAt: 1_797_370_000 },
            { windowId: "week", usedPercent: 40, windowSeconds: 604_800 },
          ],
        }),
      },
    ];

    const { accounts, toPersist } = mergeRuntimeQuotaObservations([accA, accB], runtimes, now);
    expect(accounts[0]!.usage.windows).toEqual([]);
    expect(accounts[1]!.usage.windows).toEqual([
      { label: "5h", weekly: false, percentLeft: 75, resetsAt: new Date(1_797_370_000 * 1000).toISOString() },
      { label: "Weekly", weekly: true, percentLeft: 60, resetsAt: null },
    ]);
    expect(accounts[1]!.usage.stale).toBe(false);
    expect(toPersist).toHaveLength(1);
    expect(toPersist[0]!.accountId).toBe("acc_CLAUDE_B");
  });

  it("keys two accounts on the same provider and label strictly by immutable accountRef, preserves isolation across reordering, and never guesses unattributed readings", () => {
    const now = 1_797_355_060_000;
    // Two accounts sharing BOTH provider (claude) AND display label ("Work"), plus a third with no reading.
    const claudeA = makeAccount({ id: "acc_CLAUDE_A", harness: "claude", label: "Work" });
    const claudeB = makeAccount({ id: "acc_CLAUDE_B", harness: "claude", label: "Work" });
    const claudeMissing = makeAccount({ id: "acc_CLAUDE_C", harness: "claude", label: "Backup" });
    const codexOnly = makeAccount({ id: "acc_CODEX_1", harness: "codex", label: "Codex" });

    const runtimes: RuntimeQuotaSource[] = [
      {
        agentId: "a_one",
        harness: "claude",
        modelReport: makeQuotaReport({
          observedAt: now - 5_000,
          accountRef: "acc_CLAUDE_A",
          windows: [{ windowId: "five-hour", remainingPercent: 88, windowSeconds: 18_000 }],
        }),
      },
      {
        agentId: "a_two",
        harness: "claude",
        modelReport: makeQuotaReport({
          observedAt: now - 3_000,
          accountRef: "acc_CLAUDE_B",
          windows: [{ windowId: "five-hour", remainingPercent: 22, windowSeconds: 18_000 }],
        }),
      },
      // Unattributed observation (no accountRef) MUST NOT be guessed onto codexOnly even though it is the sole codex account.
      {
        agentId: "a_codex",
        harness: "codex",
        modelReport: makeQuotaReport({
          observedAt: now - 1_000,
          windows: [{ windowId: "primary", usedPercent: 100, windowSeconds: 604_800 }],
        }),
      },
    ];

    // Forward order
    const forward = mergeRuntimeQuotaObservations([claudeA, claudeB, claudeMissing, codexOnly], runtimes, now);
    expect(forward.accounts[0]!.usage.windows[0]?.percentLeft).toBe(88);
    expect(forward.accounts[1]!.usage.windows[0]?.percentLeft).toBe(22);
    expect(forward.accounts[2]!.usage.windows).toEqual([]);
    expect(forward.accounts[3]!.usage.windows).toEqual([]);

    // Reordered accounts: readings still follow immutable accountRef, never position or label.
    const reordered = mergeRuntimeQuotaObservations([claudeMissing, claudeB, claudeA], runtimes, now);
    expect(reordered.accounts[0]!.usage.windows).toEqual([]);
    expect(reordered.accounts[1]!.usage.windows[0]?.percentLeft).toBe(22);
    expect(reordered.accounts[2]!.usage.windows[0]?.percentLeft).toBe(88);
  });

  it("never overwrites newer persisted windows with an older observation and flags aged cached windows stale", () => {
    const now = 1_797_355_060_000;
    const freshIso = new Date(now - 60_000).toISOString();
    const agedIso = new Date(now - USAGE_STALE_AFTER_MS - 60_000).toISOString();

    const freshAcc = makeAccount({
      id: "acc_FRESH",
      harness: "claude",
      usage: {
        windows: [{ label: "5h", weekly: false, percentLeft: 90, resetsAt: null }],
        observedAt: freshIso,
        stale: false,
      },
    });
    const agedAcc = makeAccount({
      id: "acc_AGED",
      harness: "codex",
      usage: {
        windows: [{ label: "Weekly", weekly: true, percentLeft: 50, resetsAt: null }],
        observedAt: agedIso,
        stale: false,
      },
    });

    const olderRuntime: RuntimeQuotaSource[] = [
      {
        agentId: "a_triage",
        harness: "claude",
        modelReport: makeQuotaReport({
          observedAt: now - 120_000,
          accountRef: "acc_FRESH",
          windows: [{ windowId: "five-hour", remainingPercent: 10, windowSeconds: 18_000 }],
        }),
      },
    ];

    const { accounts, toPersist } = mergeRuntimeQuotaObservations([freshAcc, agedAcc], olderRuntime, now);
    expect(accounts[0]!.usage.windows[0]?.percentLeft).toBe(90);
    expect(accounts[0]!.usage.stale).toBe(false);
    expect(accounts[1]!.usage.windows[0]?.percentLeft).toBe(50);
    expect(accounts[1]!.usage.stale).toBe(true);
    expect(toPersist).toEqual([]);
  });

  it("deduplicates recordObservedUsage persistence across repeated reads", async () => {
    const now = 1_797_355_060_000;
    const acc = makeAccount({ id: "acc_DEDUP", harness: "claude" });
    const report = makeQuotaReport({
      observedAt: now - 5_000,
      accountRef: "acc_DEDUP",
      windows: [{ windowId: "five-hour", usedPercent: 20, windowSeconds: 18_000 }],
    });
    const fakeDb = {
      execute: vi.fn(async (stmt: string | { sql: string }) => {
        const sql = typeof stmt === "string" ? stmt : stmt.sql;
        if (sql.includes("FROM core_shared_runtime_status_v1")) {
          return {
            rows: [
              {
                runtime_id: "rt_1",
                agent_id: "a_triage",
                harness: "claude",
                status: "online",
                mode: "headed",
                backend: "claude",
                cwd: "/tmp",
                started_at: now - 60_000,
                updated_at: now - 1_000,
                model_report_revision: 1,
                model_report_json: JSON.stringify(report),
                supervision_revision: 0,
                supervision_report_json: null,
                name: "triage",
                metadata_json: "{}",
              },
            ],
          };
        }
        return { rows: [] };
      }),
    };
    const recordObservedUsage = vi.fn(async () => acc);
    const provider = { recordObservedUsage } as unknown as AccountsProviderPort;

    const first = await enrichAccountsWithObservedQuota([acc], {
      canonicalDb: () => fakeDb as never,
      provider,
      nowMs: now,
    });
    const second = await enrichAccountsWithObservedQuota([acc], {
      canonicalDb: () => fakeDb as never,
      provider,
      nowMs: now,
    });

    expect(first[0]!.usage.windows[0]?.percentLeft).toBe(80);
    expect(second[0]!.usage.windows[0]?.percentLeft).toBe(80);
    expect(recordObservedUsage).toHaveBeenCalledTimes(1);
    expect(recordObservedUsage).toHaveBeenCalledWith(
      "acc_DEDUP",
      [{ label: "5h", weekly: false, percentLeft: 80, resetsAt: null }],
      new Date(now - 5_000).toISOString(),
    );
  });
});

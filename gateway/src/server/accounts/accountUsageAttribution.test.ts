/**
 * T-1939 A3 & A4 (Gateway accounts layer):
 * - Two accounts on one machine never bleed quota/usage across accountRef boundaries.
 * - Usage/quota observations are attributed strictly to the account actually used.
 */
import { beforeEach, describe, expect, it } from "vitest";
import {
  ModelEvidenceCapability,
  TelemetryAvailability,
  type RuntimeModelReport,
} from "@shared/types";
import { parseRuntimeModelReport } from "@server/projection/modelReport";
import type { AccountView } from "./provider";
import {
  clearQuotaPersistCacheForTests,
  mergeRuntimeQuotaObservations,
  type RuntimeQuotaSource,
} from "./quotaMerge";

function makeAccount(id: string, label: string, expectedHandle: string): AccountView {
  return {
    id,
    harness: "agy",
    label,
    profileMode: "isolated",
    expectedHandle,
    status: "active",
    signinHint: null,
    configVersion: 1,
    configDrifted: false,
    authRevision: 1,
    lastVerifiedAt: null,
    attachedIdentities: [],
    usage: { windows: [], observedAt: null, stale: false },
  };
}

function makeQuotaReport(observedAt: number, accountRef: string, usedPercent: number): RuntimeModelReport {
  return parseRuntimeModelReport({
    backend: "agy",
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
        accountRef,
        observation: {
          metadata: {
            nativeSessionId: `sess_${accountRef}`,
            source: "proxy.quota_observed",
            observedAt,
          },
          providerId: "google.cloudcode",
          windows: [
            {
              windowId: "five-hour",
              units: "percent",
              usedPercent,
              remainingPercent: 100 - usedPercent,
              windowSeconds: 18_000,
            },
          ],
        },
      },
    },
  });
}

describe("Gateway multi-account usage attribution and isolation", () => {
  beforeEach(() => {
    clearQuotaPersistCacheForTests();
  });

  it("attributes observed usage strictly to the accountRef actually used with zero bleed onto sibling account", () => {
    const nowMs = 1_797_355_000_000;
    const personal = makeAccount("acc_personal", "Personal", "personal@example.com");
    const work = makeAccount("acc_work", "Work", "work@example.com");

    // Agent A was originally attached to personal, then live-swapped to work (runtime reports accountRef=acc_work).
    const runtimes: RuntimeQuotaSource[] = [
      {
        agentId: "agt_shared",
        harness: "agy",
        accountRef: "acc_work",
        modelReport: makeQuotaReport(nowMs - 5_000, "acc_work", 68),
      },
      {
        agentId: "agt_personal_only",
        harness: "agy",
        accountRef: "acc_personal",
        modelReport: makeQuotaReport(nowMs - 2_000, "acc_personal", 12),
      },
    ];

    const merged = mergeRuntimeQuotaObservations([personal, work], runtimes, nowMs).accounts;
    const mergedPersonal = merged.find((a) => a.id === "acc_personal")!;
    const mergedWork = merged.find((a) => a.id === "acc_work")!;

    expect(mergedWork.usage.windows).toHaveLength(1);
    expect(mergedWork.usage.windows[0]!.percentLeft).toBe(32);
    expect(mergedPersonal.usage.windows).toHaveLength(1);
    expect(mergedPersonal.usage.windows[0]!.percentLeft).toBe(88);
  });

  it("never spills work-account usage onto an idle personal account when only work ran", () => {
    const nowMs = 1_797_355_000_000;
    const personal = makeAccount("acc_personal", "Personal", "personal@example.com");
    const work = makeAccount("acc_work", "Work", "work@example.com");

    const runtimes: RuntimeQuotaSource[] = [
      {
        agentId: "agt_work",
        harness: "agy",
        accountRef: "acc_work",
        modelReport: makeQuotaReport(nowMs - 1_000, "acc_work", 91),
      },
    ];

    const merged = mergeRuntimeQuotaObservations([personal, work], runtimes, nowMs).accounts;
    const mergedPersonal = merged.find((a) => a.id === "acc_personal")!;
    const mergedWork = merged.find((a) => a.id === "acc_work")!;

    expect(mergedWork.usage.windows[0]!.percentLeft).toBe(9);
    expect(mergedPersonal.usage.windows).toEqual([]);
    expect(mergedPersonal.usage.observedAt).toBeNull();
  });
});

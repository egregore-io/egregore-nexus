// @vitest-environment node
import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { createClient, type Client } from "@libsql/client";

import {
  bootstrapGatewayCutoverTestDb,
  seedSharedIdentity,
  seedSharedRuntime,
} from "../read/tests/sharedViewTestSchema";
import { canonicalSessionModelReport } from "../read/canonical";
import { createGatewayNowStore } from "../now/nowStore.mjs";
import { makeDispatch } from "../httpApi/v1/$";
import {
  formatModelSwitchFailureMessage,
  parseSessionAcpState,
  projectSessionModels,
  QUEUE_MODEL_SWITCH,
} from "./session";
import { Kind, Tier } from "@shared/types";

const databases: Client[] = [];
afterEach(() => {
  for (const db of databases.splice(0)) db.close();
});

const fixtureModelReport = JSON.parse(
  readFileSync(resolve("../core/crates/nexus-contracts/fixtures/runtime.model_report.json"), "utf8"),
).modelReport as Record<string, unknown>;
const fixtureModelReportRevision = Number(fixtureModelReport.reportRevision);
const fixtureModelReportJson = JSON.stringify(fixtureModelReport);

describe("headed session model catalog & native switching (canonical + NowStore + HTTP)", () => {
  it("resolves canonicalSessionModelReport when identities plugin is active and session_id/active_session_id are NULL", async () => {
    const db = createClient({ url: ":memory:" });
    databases.push(db);
    await bootstrapGatewayCutoverTestDb(db);
    await seedSharedIdentity(db, {
      agentId: "a_triage",
      name: "triage",
      activeSessionId: null,
    });
    await seedSharedRuntime(db, {
      runtimeId: "s_triage",
      agentId: "a_triage",
      sessionId: null,
      harness: "claude",
      mode: "headed",
      status: "online",
      startedAt: 1_780_000_000_000,
      updatedAt: 1_780_000_000_000,
      modelReportRevision: fixtureModelReportRevision,
      modelReportJson: fixtureModelReportJson,
    });

    // Live nexus.db shape: r.session_id IS NULL and d.active_session_id IS NULL -> falls back to r.runtime_id.
    const found = await canonicalSessionModelReport(db, {
      agentId: "a_triage",
      runtimeId: "s_triage",
      sessionId: "s_triage",
    });
    expect(found.report).toEqual(fixtureModelReport);

    // Distinct active_session_id still fails closed on mismatch!
    await seedSharedIdentity(db, {
      agentId: "a_triage_distinct",
      name: "triage-distinct",
      activeSessionId: "s_distinct",
    });
    await seedSharedRuntime(db, {
      runtimeId: "r_triage_distinct",
      agentId: "a_triage_distinct",
      sessionId: null,
      harness: "claude",
      mode: "headed",
      status: "online",
      startedAt: 1_780_000_000_000,
      updatedAt: 1_780_000_000_000,
      modelReportRevision: fixtureModelReportRevision,
      modelReportJson: fixtureModelReportJson,
    });
    await expect(
      canonicalSessionModelReport(db, {
        agentId: "a_triage_distinct",
        runtimeId: "r_triage_distinct",
        sessionId: "r_triage_distinct",
      }),
    ).rejects.toThrow("model report binding mismatch");

    const distinct = await canonicalSessionModelReport(db, {
      agentId: "a_triage_distinct",
      runtimeId: "r_triage_distinct",
      sessionId: "s_distinct",
    });
    expect(distinct.report).toEqual(fixtureModelReport);
  });

  it("NowStore.getSessionModelReport falls back to runtimeId when sessionId is null, and fails closed on distinct mismatch", () => {
    const store = createGatewayNowStore();
    store.applyBootstrapSnapshot({
      daemonEpoch: "boot_1",
      identities: [{ agentId: "a_pa", name: "PA", project: "default", tier: "agent" }],
      runtimes: [
        {
          runtimeId: "s_pa",
          sessionId: null,
          agentId: "a_pa",
          harness: "claude",
          mode: "headed",
          status: "online",
          modelReport: fixtureModelReport,
        },
        {
          runtimeId: "r_distinct",
          sessionId: "s_distinct_2",
          agentId: "a_pa",
          harness: "claude",
          mode: "headed",
          status: "online",
          modelReport: fixtureModelReport,
        },
      ],
    });

    expect(
      store.getSessionModelReport({ agentId: "a_pa", runtimeId: "s_pa", sessionId: "s_pa" })?.report,
    ).toEqual(fixtureModelReport);
    expect(
      store.getSessionModelReport({ agentId: "a_pa", runtimeId: "r_distinct", sessionId: "r_distinct" }),
    ).toBeUndefined();
    expect(
      store.getSessionModelReport({ agentId: "a_pa", runtimeId: "r_distinct", sessionId: "s_distinct_2" })?.report,
    ).toEqual(fixtureModelReport);
  });

  it("enriches modelSwitch.rejected with a short human-readable message for Lens", () => {
    const projected = projectSessionModels(
      parseSessionAcpState(
        {
          version: 1,
          binding: { agentId: "a_triage", runtimeId: "s_triage", sessionId: "s_triage" },
          backend: "headed",
          revision: 2,
          initialize: null,
          session: null,
          methods: [QUEUE_MODEL_SWITCH],
          modelCatalog: {
            source: "claude.cli.initialize",
            effortAvailability: "available",
            options: [{ modelId: "claude-opus-4-6", name: "Opus 4.6", efforts: ["high"], effortAvailability: "available" }],
          },
          modelSwitch: {
            revision: 2,
            rejected: { reason: "native_model_rejected", modelId: "claude-opus-4-6" },
          },
        },
        { agentId: "a_triage", sessionId: "s_triage" },
      ),
    );
    expect((projected.modelSwitch as any)?.rejected?.message).toBe("Harness rejected the requested model.");
    expect(formatModelSwitchFailureMessage("model not available on this plan")).toBe("model not available on this plan");

    const notSentProjected = projectSessionModels(
      parseSessionAcpState(
        {
          version: 1,
          binding: { agentId: "a_peer", runtimeId: "s_peer", sessionId: "s_peer" },
          backend: "headed",
          revision: 3,
          initialize: null,
          session: null,
          methods: [QUEUE_MODEL_SWITCH],
          modelCatalog: {
            source: "claude.cli.initialize",
            effortAvailability: "available",
            options: [{ modelId: "claude-opus-4-6", name: "Opus 4.6", efforts: ["high"], effortAvailability: "available" }],
          },
          modelSwitch: {
            revision: 3,
            notSent: {
              reason: "model_command_not_sent",
              stageGuard: "native_turn_unknown",
              modelId: "claude-opus-4-6",
            },
          },
        },
        { agentId: "a_peer", sessionId: "s_peer" },
      ),
    );
    expect((notSentProjected.modelSwitch as any)?.notSent?.message).toBe(
      "Agent state is not yet known after restart; send it a message first.",
    );
  });

  it("GET /models returns 200 with modelCatalog & POST /acp switches model for headed claude, codex, and agy (never 502)", async () => {
    const db = createClient({ url: ":memory:" });
    databases.push(db);
    await bootstrapGatewayCutoverTestDb(db);

    const cases = [
      {
        agentId: "a_claude",
        sessionId: "s_claude",
        name: "triage",
        harness: "claude",
        source: "claude.cli.initialize",
        option: { modelId: "claude-opus-4-6", name: "Opus 4.6", efforts: ["low", "high"], effortAvailability: "available" as const },
        switchTo: "claude-opus-4-6",
      },
      {
        agentId: "a_codex",
        sessionId: "s_codex",
        name: "timber",
        harness: "codex",
        source: "codex.appserver.model/list",
        option: { modelId: "gpt-5.4", name: "GPT-5.4", efforts: ["medium", "high"], effortAvailability: "available" as const },
        switchTo: "gpt-5.4",
      },
      {
        agentId: "a_agy",
        sessionId: "s_agy",
        name: "rover",
        harness: "agy",
        source: "agy.pty.model_catalog",
        option: { modelId: "gemini-4-neon", name: "Gemini Neon", efforts: ["low", "high"], effortAvailability: "available" as const },
        switchTo: "gemini-4-neon",
      },
    ];

    for (const c of cases) {
      await seedSharedIdentity(db, {
        agentId: c.agentId,
        name: c.name,
        activeSessionId: null,
      });
      await seedSharedRuntime(db, {
        runtimeId: c.sessionId,
        agentId: c.agentId,
        sessionId: null,
        harness: c.harness,
        mode: "headed",
        status: "online",
        startedAt: 1_780_000_000_000,
        updatedAt: 1_780_000_000_000,
        // Omit modelReportJson for agy to also verify graceful degradation when no stored report exists.
        ...(c.harness !== "agy"
          ? {
              modelReportRevision: fixtureModelReportRevision,
              modelReportJson: fixtureModelReportJson,
            }
          : {}),
      });
    }

    const switchCalls: Array<{ agentId: string; method: string; params: unknown }> = [];
    const sessionAcp = {
      state: vi.fn(async (b: { agentId: string; sessionId: string }) => {
        const c = cases.find(x => x.agentId === b.agentId)!;
        return {
          version: 1,
          binding: { agentId: c.agentId, runtimeId: c.sessionId, sessionId: c.sessionId },
          backend: "headed",
          revision: 1,
          nativeSessionId: `nat_${c.harness}`,
          initialize: null,
          session: null,
          methods: [QUEUE_MODEL_SWITCH],
          modelCatalog: {
            source: c.source,
            effortAvailability: "available",
            options: [c.option],
          },
        };
      }),
      call: vi.fn(async (b: { agentId: string; sessionId: string }, method: string, params: unknown) => {
        switchCalls.push({ agentId: b.agentId, method, params });
        return {
          ok: true,
          modelSwitch: { status: "queued", modelId: (params as { modelId?: string })?.modelId },
        };
      }),
    };

    const dispatch = makeDispatch({
      db: async () => db,
      canonicalDb: async () => db,
      authMode: "local-operator",
      verifyLocalOperatorToken: async (token: string) => token === "nx_op_models_test",
      sessionAcp,
    } as any);

    for (const c of cases) {
      const getRes = await dispatch(
        new Request(`http://localhost/api/v1/sessions/${c.sessionId}/models?agentId=${c.agentId}`, {
          method: "GET",
          headers: { "x-nexus-operator-token": "nx_op_models_test" },
        }),
      );
      expect(getRes.status, `${c.harness} GET /models must return 200 (not 502)`).toBe(200);
      const body = await getRes.json();
      expect(body.availability).toBe("available");
      expect(body.backend).toBe("headed");
      expect(body.modelCatalog?.options).toHaveLength(1);
      expect(body.modelCatalog?.options[0]?.modelId).toBe(c.option.modelId);

      const postRes = await dispatch(
        new Request(`http://localhost/api/v1/sessions/${c.sessionId}/acp?agentId=${c.agentId}`, {
          method: "POST",
          headers: {
            "content-type": "application/json",
            "x-nexus-operator-token": "nx_op_models_test",
          },
          body: JSON.stringify({
            jsonrpc: "2.0",
            id: 1,
            method: QUEUE_MODEL_SWITCH,
            params: { sessionId: c.sessionId, modelId: c.switchTo, effort: "high" },
          }),
        }),
      );
      expect(postRes.status, `${c.harness} POST queue_model_switch must return 200`).toBe(200);
    }

    expect(switchCalls).toHaveLength(3);
    expect(switchCalls.map(s => s.method)).toEqual([
      QUEUE_MODEL_SWITCH,
      QUEUE_MODEL_SWITCH,
      QUEUE_MODEL_SWITCH,
    ]);
  });
});

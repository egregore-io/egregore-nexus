// @vitest-environment node
import { describe, expect, it } from "vitest";
import { handle, type ApiDeps, type ApiRequest } from "./router";
import type { GatewayCallerIdentity } from "./http";
import { Kind, Tier } from "@shared/types";

const CALLER: GatewayCallerIdentity = {
  name: "operator-test",
  project: "nexus",
  sessionId: "s_operator_test",
  runtimeId: "s_operator_test",
  clientKey: "ck_operator_test",
  kind: Kind.Human,
  tier: Tier.Admin,
  credentialFacet: "human",
  scopes: ["admin:*"],
};

function makeRequest(overrides: Partial<ApiRequest> = {}): ApiRequest {
  return {
    method: "GET",
    path: "/api/v1/sessions/s_idle_1/idle-status",
    query: {},
    headers: {},
    caller: CALLER,
    ...overrides,
  };
}

describe("GET /api/v1/sessions/:sessionId/idle-status", () => {
  it("reads req.query.settleMs with and without settleMs and rejects invalid values", async () => {
    const submitted: Array<{ kind: string; payload: Record<string, unknown> }> = [];
    const deps: ApiDeps = {
      db: () => {
        throw new Error("db should not be called by getSessionIdleStatus");
      },
      commands: {
        async submit<T = unknown>(kind: string, payload: unknown): Promise<T> {
          const rec = (payload ?? {}) as Record<string, unknown>;
          submitted.push({ kind, payload: rec });
          return { truly_idle: true, settleMs: rec.settleMs } as T;
        },
      },
    };

    const withoutSettle = await handle(makeRequest(), deps);
    expect(withoutSettle).toMatchObject({
      status: 200,
      body: { truly_idle: true, settleMs: 0 },
    });

    const withSettle = await handle(
      makeRequest({ query: { settleMs: "2500" } }),
      deps,
    );
    expect(withSettle).toMatchObject({
      status: 200,
      body: { truly_idle: true, settleMs: 2500 },
    });

    const invalidSettle = await handle(
      makeRequest({ query: { settleMs: "-5" } }),
      deps,
    );
    expect(invalidSettle).toMatchObject({
      status: 400,
      body: { error: { code: "bad_request" } },
    });

    expect(submitted).toEqual([
      { kind: "session.idle_status", payload: { sessionId: "s_idle_1", settleMs: 0 } },
      { kind: "session.idle_status", payload: { sessionId: "s_idle_1", settleMs: 2500 } },
    ]);
  });
});

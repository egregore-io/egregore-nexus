// @vitest-environment node
import { createClient } from "@libsql/client";
import { describe, expect, it, vi } from "vitest";

import { initSchema } from "@server/conversation/store";
import { migrateGatewayStore } from "@server/store/migrations";
import { issueOperatorBearerToken } from "@server/identity/bearer";
import { makeDispatch } from "@server/httpApi/v1/$";
import { handle, type ApiDeps } from "./router";
import { GatewayError } from "./http";
import { COMMAND_KINDS } from "@server/command/ingress";
import { Kind, Locality, Tier } from "@shared/types";

const OPERATOR_CALLER = {
  name: "owner",
  project: "default",
  kind: Kind.Human,
  locality: Locality.Local,
  tier: Tier.Admin,
  scopes: ["admin:*"],
};

describe("pre-session harness models and launch model/effort contract", () => {
  it("GET /api/v1/harnesses/:kind/models dispatches harness.models with optional refresh flag", async () => {
    const submitted: Array<{ kind: string; req: unknown }> = [];
    const payload = {
      kind: "opencode",
      version: "2.6.7",
      status: "ok",
      refreshing: false,
      checkedAtMs: 1_798_023_000_000,
      cachedAtMs: 1_798_022_990_000,
      defaultModel: null,
      defaultEffort: null,
      suggestedModel: "opencode/big-pickle",
      suggestedByProvider: { openai: "openai/gpt-5.3" },
      models: [
        {
          id: "opencode/big-pickle",
          name: "Big Pickle",
          provider: "opencode",
          free: true,
          requiresSignIn: false,
          efforts: [],
          defaultEffort: null,
        },
      ],
    };
    const deps: ApiDeps = {
      db: () => {
        throw new Error("not used");
      },
      commands: {
        submit: vi.fn(async (kind: string, req: unknown) => {
          submitted.push({ kind, req });
          return payload;
        }),
      } as any,
    };

    const res = await handle(
      {
        method: "GET",
        path: "/api/v1/harnesses/opencode/models",
        query: {},
        headers: {},
        caller: OPERATOR_CALLER,
      },
      deps,
    );
    expect(res.status).toBe(200);
    expect(res.body).toEqual(payload);

    const refreshed = await handle(
      {
        method: "GET",
        path: "/api/v1/harnesses/opencode/models",
        query: { refresh: "1" },
        headers: {},
        caller: OPERATOR_CALLER,
      },
      deps,
    );
    expect(refreshed.status).toBe(200);
    expect(submitted).toEqual([
      { kind: "harness.models", req: { kind: "opencode" } },
      { kind: "harness.models", req: { kind: "opencode", refresh: true } },
    ]);
  });

  it("advertises harnessModels and launchModelEffort in GET /api/v1/capabilities", async () => {
    const deps: ApiDeps = {
      db: () => {
        throw new Error("not used");
      },
      commands: { submit: vi.fn() } as any,
    };
    const res = await handle(
      {
        method: "GET",
        path: "/api/v1/capabilities",
        query: {},
        headers: {},
        caller: OPERATOR_CALLER,
      },
      deps,
    );
    expect(res.status).toBe(200);
    const body = res.body as any;
    expect(body.protocol.surfaces.harnessModels).toEqual({
      version: 1,
      launchModelEffort: true,
    });
    expect(body.routes).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          method: "GET",
          path: "/api/v1/harnesses/{kind}/models",
          read: "harness.models",
        }),
      ]),
    );
  });

  it("POST /api/v1/agents forwards model and effort and maps model_refused / effort_unsupported to 400 error codes", async () => {
    const calls: Array<{ kind: string; req: unknown }> = [];
    const deps: ApiDeps = {
      db: () => {
        throw new Error("not used");
      },
      commands: {
        submit: vi.fn(async (kind: string, req: unknown) => {
          calls.push({ kind, req });
          const r = req as { model?: string; effort?: string };
          if (r.model === "bad-model") {
            throw new GatewayError(-32602, "model_refused: model 'bad-model' is not available on opencode");
          }
          if (r.effort === "ultra") {
            throw new GatewayError(-32602, "effort_unsupported: effort 'ultra' is not supported for this model");
          }
          return { sessionId: "s_new_1" };
        }),
      } as any,
    };

    const okRes = await handle(
      {
        method: "POST",
        path: "/api/v1/agents",
        query: {},
        headers: {},
        body: {
          kind: "opencode",
          name: "picker-test",
          headless: true,
          model: "opencode/big-pickle",
          effort: "high",
        },
        caller: OPERATOR_CALLER,
      },
      deps,
    );
    expect(okRes.status).toBe(201);
    expect(calls[0]).toEqual({
      kind: COMMAND_KINDS.adminSpawn,
      req: {
        kind: "opencode",
        name: "picker-test",
        headless: true,
        model: "opencode/big-pickle",
        effort: "high",
      },
    });

    const badModel = await handle(
      {
        method: "POST",
        path: "/api/v1/agents",
        query: {},
        headers: {},
        body: { kind: "opencode", headless: true, model: "bad-model" },
        caller: OPERATOR_CALLER,
      },
      deps,
    );
    expect(badModel.status).toBe(400);
    expect(badModel.body).toEqual({
      error: {
        code: "model_refused",
        message: "model 'bad-model' is not available on opencode",
      },
    });

    const badEffort = await handle(
      {
        method: "POST",
        path: "/api/v1/agents",
        query: {},
        headers: {},
        body: { kind: "codex", headless: true, model: "gpt-5.4", effort: "ultra" },
        caller: OPERATOR_CALLER,
      },
      deps,
    );
    expect(badEffort.status).toBe(400);
    expect(badEffort.body).toEqual({
      error: {
        code: "effort_unsupported",
        message: "effort 'ultra' is not supported for this model",
      },
    });
  });

  it("enforces agent:read scope boundary on GET /api/v1/harnesses/:kind/models (401 unauth, 403 message:read, 200 agent:read)", async () => {
    const db = createClient({ url: ":memory:" });
    await initSchema(db);
    await migrateGatewayStore(db);
    try {
      const tokenDeps = { db, now: () => 1_700_000_000_000 };
      const msgOnly = await issueOperatorBearerToken(
        { name: "msg-reader", scopes: ["message:read"] },
        tokenDeps,
      );
      const agentReader = await issueOperatorBearerToken(
        { name: "agent-reader", scopes: ["agent:read"] },
        tokenDeps,
      );
      const dispatch = makeDispatch({
        db: async () => db,
        canonicalDb: () => db,
        authMode: "remote",
        now: tokenDeps.now,
        commands: {
          submit: vi.fn(async () => ({
            kind: "opencode",
            version: "2.6.7",
            status: "ok",
            refreshing: false,
            checkedAtMs: 1_700_000_000_000,
            cachedAtMs: 1_700_000_000_000,
            defaultModel: null,
            defaultEffort: null,
            suggestedModel: "opencode/big-pickle",
            models: [],
          })),
        } as any,
      });

      const unauth = await dispatch(
        new Request("http://127.0.0.1/api/v1/harnesses/opencode/models"),
      );
      expect(unauth.status).toBe(401);

      const forbidden = await dispatch(
        new Request("http://127.0.0.1/api/v1/harnesses/opencode/models", {
          headers: { authorization: `Bearer ${msgOnly.accessToken}` },
        }),
      );
      expect(forbidden.status).toBe(403);

      const allowed = await dispatch(
        new Request("http://127.0.0.1/api/v1/harnesses/opencode/models", {
          headers: { authorization: `Bearer ${agentReader.accessToken}` },
        }),
      );
      expect(allowed.status).toBe(200);
      const json = (await allowed.json()) as any;
      expect(json.kind).toBe("opencode");
      expect(json.suggestedModel).toBe("opencode/big-pickle");
    } finally {
      db.close();
    }
  });
});

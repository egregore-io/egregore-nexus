// @vitest-environment node
import { describe, expect, it } from "vitest";

import { handle, type ApiDeps } from "./router";
import { GatewayError } from "./http";
import { Kind, Locality, Tier } from "@shared/types";

describe("Gateway provider limit reset hint exposure", () => {
  it("exposes resetUnixMs, resetAt, and Retry-After when a command fails with ProviderLimit reset_at_ms", async () => {
    const resetUnixMs = Date.now() + 90_000;
    const deps: ApiDeps = {
      db: () => {
        throw new Error("not used");
      },
      commands: {
        submit: async () => {
          throw new GatewayError(
            -32603,
            `HarnessId("opencode") provider limit for s_1 (RateLimit); reset_at_ms=${resetUnixMs}`,
          );
        },
      } as any,
    };

    const res = await handle(
      {
        method: "POST",
        path: "/api/v1/agents",
        query: {},
        headers: {},
        body: { kind: "opencode", name: "fresh-oc", headless: true, initialPrompt: "hi" },
        caller: {
          name: "owner",
          project: "default",
          kind: Kind.Human,
          locality: Locality.Local,
          tier: Tier.Admin,
          scopes: ["admin:*"],
        },
      },
      deps,
    );

    expect(res.status).toBe(500);
    expect(res.body).toEqual({
      error: {
        code: "internal_error",
        message: `HarnessId("opencode") provider limit for s_1 (RateLimit); reset_at_ms=${resetUnixMs}`,
        resetUnixMs,
        resetAt: new Date(resetUnixMs).toISOString(),
      },
    });
    expect(Number(res.headers?.["Retry-After"])).toBeGreaterThanOrEqual(80);
  });

  it("omits reset fields when ProviderLimit has no reset_at_ms", async () => {
    const deps: ApiDeps = {
      db: () => {
        throw new Error("not used");
      },
      commands: {
        submit: async () => {
          throw new GatewayError(
            -32603,
            'HarnessId("opencode") provider limit for s_2 (RateLimit)',
          );
        },
      } as any,
    };

    const res = await handle(
      {
        method: "POST",
        path: "/api/v1/agents",
        query: {},
        headers: {},
        body: { kind: "opencode", name: "fresh-oc-2", headless: true, initialPrompt: "hi" },
        caller: {
          name: "owner",
          project: "default",
          kind: Kind.Human,
          locality: Locality.Local,
          tier: Tier.Admin,
          scopes: ["admin:*"],
        },
      },
      deps,
    );

    expect(res.body).toEqual({
      error: {
        code: "internal_error",
        message: 'HarnessId("opencode") provider limit for s_2 (RateLimit)',
      },
    });
    expect(res.headers?.["Retry-After"]).toBeUndefined();
  });

  it("exposes clear provider auth reasons (expired, no_credit, invalid_key) as structured error codes", async () => {
    const cases = [
      {
        message:
          'HarnessId("opencode") operator action required for s_1 (Your OpenCode key has expired; auth_reason=expired)',
        code: "provider_key_expired",
        authReason: "expired",
        userMessage: "Your OpenCode key has expired",
      },
      {
        message:
          'HarnessId("opencode") operator action required for s_2 (Your OpenCode account has no credit; auth_reason=no_credit)',
        code: "provider_no_credit",
        authReason: "no_credit",
        userMessage: "Your OpenCode account has no credit",
      },
      {
        message:
          'HarnessId("opencode") operator action required for s_3 (Your OpenCode key is invalid; auth_reason=invalid_key)',
        code: "provider_invalid_key",
        authReason: "invalid_key",
        userMessage: "Your OpenCode key is invalid",
      },
    ];

    for (const tc of cases) {
      const deps: ApiDeps = {
        db: () => {
          throw new Error("not used");
        },
        commands: {
          submit: async () => {
            throw new GatewayError(-32603, tc.message);
          },
        } as any,
      };
      const res = await handle(
        {
          method: "POST",
          path: "/api/v1/agents",
          query: {},
          headers: {},
          body: { kind: "opencode", name: "fresh-oc-auth", headless: true, initialPrompt: "hi" },
          caller: {
            name: "owner",
            project: "default",
            kind: Kind.Human,
            locality: Locality.Local,
            tier: Tier.Admin,
            scopes: ["admin:*"],
          },
        },
        deps,
      );
      expect(res.status).toBe(500);
      expect(res.body).toEqual({
        error: {
          code: tc.code,
          message: tc.message,
          authReason: tc.authReason,
          userMessage: tc.userMessage,
        },
      });
    }
  });
});

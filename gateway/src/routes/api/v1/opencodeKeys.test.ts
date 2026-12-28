// @vitest-environment node
/**
 * OpenCode BYOK (user-supplied API key) verification, native CLI listing/saving/removal,
 * OAuth preservation, and fail-closed HTTP authorization tests.
 */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { Kind, Locality, Tier } from "@shared/types";
import { handle } from "@server/api/router";
import type { ApiDeps, ApiRequest, GatewayCallerIdentity } from "@server/api/http";
import {
  OpenCodeKeyManager,
  buildOpenCodeSpawnSpec,
  resolveOpenCodeBinary,
  type OpenCodeCommandResult,
  type OpenCodeCommandRunner,
} from "@server/accounts/opencodeKeys";

function req(
  method: string,
  reqPath: string,
  caller?: GatewayCallerIdentity,
  body?: unknown,
  query: Record<string, string> = {},
): ApiRequest {
  return { method, path: reqPath, query, headers: {}, caller, body };
}

const humanOperator: GatewayCallerIdentity = {
  principalId: "local:operator",
  name: "operator",
  project: "default",
  kind: Kind.Human,
  tier: Tier.Admin,
  locality: Locality.Local,
  scopes: ["admin:*"],
};

const humanReader: GatewayCallerIdentity = {
  principalId: "local:reader",
  name: "operator",
  project: "default",
  kind: Kind.Human,
  tier: Tier.Agent,
  locality: Locality.Local,
  scopes: ["accounts:read"],
};

const privilegedAgent: GatewayCallerIdentity = {
  principalId: "agent:agt_01PRIV",
  name: "priv-agent",
  project: "default",
  kind: Kind.Agent,
  tier: Tier.Admin,
  locality: Locality.Local,
  agentId: "agt_01PRIV",
  clientKey: "ck_priv",
  scopes: ["admin:*", "accounts:read"],
};

const standardAgent: GatewayCallerIdentity = {
  principalId: "agent:agt_01WORK",
  name: "worker-agent",
  project: "default",
  kind: Kind.Agent,
  tier: Tier.Agent,
  locality: Locality.Local,
  agentId: "agt_01WORK",
  clientKey: "ck_work",
  scopes: ["message:read"],
};

const deviceCaller: GatewayCallerIdentity = {
  principalId: "device:dev_01",
  name: "operator",
  project: "default",
  kind: Kind.Human,
  tier: Tier.Admin,
  locality: Locality.Local,
  scopes: ["admin:*"],
  devicePrincipal: {
    deviceId: "dev_01",
    sessionId: "sess_01",
    keyEpoch: 1,
    policyRevision: 1,
    grantRevision: 1,
    scopes: new Set(["read", "operate"]),
    resources: {
      agentIds: [],
      threadIds: [],
      projectIds: [],
      operateActions: [],
      denyAgentIds: [],
      denyThreadIds: [],
    },
    operateExpiresAt: Date.now() + 60_000,
  },
};

function makeDeps(openCodeKeyManager: OpenCodeKeyManager): ApiDeps {
  return {
    db: () => {
      throw new Error("db unused in opencodeKeys tests");
    },
    openCodeKeyManager,
  };
}

interface MockStoredCredential {
  id: string;
  integrationID: string;
  label: string;
  method: string;
  key?: string;
}

function createFakeOpenCodeCli(initial: MockStoredCredential[] = []) {
  const store: MockStoredCredential[] = initial.map((c) => ({ ...c }));
  const calls: Array<{ args: string[]; stdin?: string; env: NodeJS.ProcessEnv }> = [];

  const runner: OpenCodeCommandRunner = async ({ args, stdin, env }): Promise<OpenCodeCommandResult> => {
    calls.push({ args: [...args], stdin, env: { ...env } });

    if (args[0] === "auth" && args[1] === "list") {
      const grouped = new Map<
        string,
        { id: string; name: string; connections: Array<{ type: string; id: string; label: string; method: string }> }
      >();
      for (const item of store) {
        const key = item.integrationID;
        let group = grouped.get(key);
        if (!group) {
          group = { id: key, name: item.label, connections: [] };
          grouped.set(key, group);
        }
        group.connections.push({
          type: "credential",
          id: item.id,
          label: item.label,
          method: item.method,
        });
      }
      return { code: 0, stdout: JSON.stringify([...grouped.values()]), stderr: "" };
    }

    if (args[0] === "auth" && args[1] === "import") {
      const parsed = JSON.parse(stdin ?? "[]") as Array<{
        id: string;
        integrationID: string;
        label: string;
        value: { type: string; key: string };
      }>;
      for (const entry of parsed) {
        if (!store.some((s) => s.id === entry.id)) {
          store.push({
            id: entry.id,
            integrationID: entry.integrationID,
            label: entry.label,
            method: entry.value.type,
            key: entry.value.key,
          });
        }
      }
      return { code: 0, stdout: "", stderr: `Imported ${parsed.length} credential` };
    }

    if (args[0] === "auth" && args[1] === "logout") {
      const target = args[2];
      const credId = args[3];
      const idx = store.findIndex((s) => s.integrationID === target && s.id === credId);
      if (idx >= 0) {
        store.splice(idx, 1);
      }
      return { code: 0, stdout: "Removed account", stderr: "" };
    }

    return { code: 1, stdout: "", stderr: `unexpected args: ${args.join(" ")}` };
  };

  return { store, calls, runner };
}

const tempDirs: string[] = [];
afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop()!;
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

describe("OpenCode BYOK key verification, storage, and HTTP routes", () => {
  it("classifies all five verification verdicts cleanly across all five providers without echoing secrets", async () => {
    const seenRequests: Array<{ url: string; headers: Headers; redirect?: RequestRedirect }> = [];
    let nextHandler: (url: string) => Promise<Response> | Response = () =>
      new Response(JSON.stringify({ data: [] }), { status: 200 });

    const manager = new OpenCodeKeyManager({
      resolveBinary: () => "/usr/bin/opencode",
      fetchImpl: async (input, init) => {
        const url = typeof input === "string" ? input : input.toString();
        seenRequests.push({
          url,
          headers: new Headers(init?.headers),
          redirect: init?.redirect,
        });
        return nextHandler(url);
      },
      now: () => new Date("2026-01-01T00:00:00.000Z"),
    });

    const deps = makeDeps(manager);
    const secret = "sk-super-secret-check-value-99999";

    // 1. works (OpenCode Zen)
    nextHandler = () => new Response(JSON.stringify({ data: [{ id: "big-pickle" }] }), { status: 200 });
    const worksRes = await handle(
      req("POST", "/api/v1/accounts/opencode/keys/check", humanOperator, {
        providerId: "opencode",
        apiKey: secret,
      }),
      deps,
    );
    expect(worksRes.status).toBe(200);
    expect(worksRes.body).toMatchObject({ providerId: "opencode", verdict: "works", httpStatus: 200 });
    expect(JSON.stringify(worksRes.body)).not.toContain(secret);
    expect(seenRequests[0]!.url).toBe("https://opencode.ai/zen/v1/models");
    expect(seenRequests[0]!.headers.get("authorization")).toBe(`Bearer ${secret}`);
    expect(seenRequests[0]!.redirect).toBe("manual");

    // 2. refused (Anthropic 401 invalid key)
    nextHandler = () =>
      new Response(
        JSON.stringify({ error: { type: "authentication_error", message: `invalid x-api-key ${secret}` } }),
        { status: 401 },
      );
    const refusedRes = await handle(
      req("POST", "/api/v1/accounts/opencode/keys/check", humanOperator, {
        providerId: "anthropic",
        apiKey: secret,
      }),
      deps,
    );
    expect(refusedRes.status).toBe(200);
    expect(refusedRes.body).toMatchObject({ providerId: "anthropic", verdict: "refused", httpStatus: 401 });
    expect(JSON.stringify(refusedRes.body)).not.toContain(secret);
    expect(seenRequests[1]!.headers.get("x-api-key")).toBe(secret);
    expect(seenRequests[1]!.headers.get("anthropic-version")).toBe("2023-06-01");

    // 3. expired (Google 400 API key expired, key passed in header and never in query string)
    nextHandler = () =>
      new Response(
        JSON.stringify({ error: { status: "INVALID_ARGUMENT", message: "API key expired. Please renew." } }),
        { status: 400 },
      );
    const expiredRes = await handle(
      req("POST", "/api/v1/accounts/opencode/keys/check", humanOperator, {
        providerId: "google",
        apiKey: secret,
      }),
      deps,
    );
    expect(expiredRes.status).toBe(200);
    expect(expiredRes.body).toMatchObject({ providerId: "google", verdict: "expired", httpStatus: 400 });
    expect(seenRequests[2]!.url).not.toContain(secret);
    expect(seenRequests[2]!.headers.get("x-goog-api-key")).toBe(secret);

    // 4a. no_credit (OpenAI 429 insufficient_quota)
    nextHandler = () =>
      new Response(
        JSON.stringify({ error: { code: "insufficient_quota", message: "You exceeded your current quota." } }),
        { status: 429 },
      );
    const noCreditOpenAI = await handle(
      req("POST", "/api/v1/accounts/opencode/keys/check", humanOperator, {
        providerId: "openai",
        apiKey: secret,
      }),
      deps,
    );
    expect(noCreditOpenAI.status).toBe(200);
    expect(noCreditOpenAI.body).toMatchObject({ providerId: "openai", verdict: "no_credit", httpStatus: 429 });

    // 4b. no_credit (OpenRouter 200 with limit_remaining <= 0)
    nextHandler = () =>
      new Response(
        JSON.stringify({ data: { limit: 10, limit_remaining: 0 } }),
        { status: 200 },
      );
    const noCreditOR = await handle(
      req("POST", "/api/v1/accounts/opencode/keys/check", humanOperator, {
        providerId: "openrouter",
        apiKey: secret,
      }),
      deps,
    );
    expect(noCreditOR.status).toBe(200);
    expect(noCreditOR.body).toMatchObject({ providerId: "openrouter", verdict: "no_credit", httpStatus: 200 });

    // 4c. no_credit (HTTP 402 Payment Required)
    nextHandler = () => new Response(JSON.stringify({ error: { message: "payment required" } }), { status: 402 });
    const noCredit402 = await handle(
      req("POST", "/api/v1/accounts/opencode/keys/check", humanOperator, {
        providerId: "openrouter",
        apiKey: secret,
      }),
      deps,
    );
    expect(noCredit402.body).toMatchObject({ verdict: "no_credit", httpStatus: 402 });

    // 5a. not_reached (network error)
    nextHandler = () => {
      throw new TypeError("fetch failed: ECONNREFUSED");
    };
    const netErr = await handle(
      req("POST", "/api/v1/accounts/opencode/keys/check", humanOperator, {
        providerId: "openai",
        apiKey: secret,
      }),
      deps,
    );
    expect(netErr.status).toBe(200);
    expect(netErr.body).toMatchObject({ providerId: "openai", verdict: "not_reached" });
    expect(JSON.stringify(netErr.body)).not.toContain(secret);

    // 5b. not_reached (HTTP 302 redirect never followed with bearer key)
    nextHandler = () => new Response("", { status: 302, headers: { Location: "https://evil.example/" } });
    const redirectRes = await handle(
      req("POST", "/api/v1/accounts/opencode/keys/check", humanOperator, {
        providerId: "openai",
        apiKey: secret,
      }),
      deps,
    );
    expect(redirectRes.body).toMatchObject({ verdict: "not_reached", httpStatus: 302 });

    // 5c. not_reached (HTTP 503 outage)
    nextHandler = () => new Response("upstream down", { status: 503 });
    const outageRes = await handle(
      req("POST", "/api/v1/accounts/opencode/keys/check", humanOperator, {
        providerId: "anthropic",
        apiKey: secret,
      }),
      deps,
    );
    expect(outageRes.body).toMatchObject({ verdict: "not_reached", httpStatus: 503 });
  });

  it("saves verified keys via stdin import, rejects unverified keys without writing, replaces old keys while preserving OAuth and other integrations, and removes safely", async () => {
    const fakeCli = createFakeOpenCodeCli([
      {
        id: "cred_existing_oauth_opencode",
        integrationID: "opencode",
        label: "OpenCode Account",
        method: "device",
      },
      {
        id: "cred_existing_go",
        integrationID: "opencode-go",
        label: "OpenCode Go 2",
        method: "device",
      },
      {
        id: "cred_old_openai_key",
        integrationID: "openai",
        label: "OpenAI",
        method: "key",
        key: "sk-old-openai-key",
      },
    ]);

    let checkStatus = 401;
    let checkBody = JSON.stringify({ error: { message: "Your API key has expired" } });
    let nextId = 1;

    const manager = new OpenCodeKeyManager({
      resolveBinary: () => "/usr/bin/opencode",
      commandRunner: fakeCli.runner,
      env: { PATH: "/usr/bin", NEXUS_INTERNAL_SECRET: "must-not-leak" },
      fetchImpl: async () => new Response(checkBody, { status: checkStatus }),
      idGenerator: () => `cred_new_${nextId++}`,
    });
    const deps = makeDeps(manager);

    // 1. Initial GET lists all 5 providers plus otherIntegrations (OpenCode Go 2) and ZERO key material
    const list1 = await handle(req("GET", "/api/v1/accounts/opencode/keys", humanReader), deps);
    expect(list1.status).toBe(200);
    const list1Json = JSON.stringify(list1.body);
    expect(list1Json).not.toContain("sk-old-openai-key");
    const body1 = list1.body as {
      providers: Array<{ providerId: string; configured: boolean; hasApiKey: boolean; hasOAuth: boolean }>;
      otherIntegrations: Array<{ providerId: string; label: string; hasOAuth: boolean }>;
    };
    expect(body1.providers.map((p) => p.providerId)).toEqual([
      "opencode",
      "openai",
      "anthropic",
      "google",
      "openrouter",
    ]);
    expect(body1.providers.find((p) => p.providerId === "opencode")).toMatchObject({
      configured: true,
      hasApiKey: false,
      hasOAuth: true,
    });
    expect(body1.providers.find((p) => p.providerId === "openai")).toMatchObject({
      configured: true,
      hasApiKey: true,
      hasOAuth: false,
    });
    expect(body1.otherIntegrations).toHaveLength(1);
    expect(body1.otherIntegrations[0]).toMatchObject({
      providerId: "opencode-go",
      label: "OpenCode Go 2",
      hasOAuth: true,
    });

    // 2. PUT with expired key returns 422 and NEVER calls opencode auth import
    const callsBeforeRejected = fakeCli.calls.length;
    const rejected = await handle(
      req("PUT", "/api/v1/accounts/opencode/keys/openai", humanOperator, {
        apiKey: "sk-expired-key-123",
      }),
      deps,
    );
    expect(rejected.status).toBe(422);
    expect(rejected.body).toMatchObject({
      saved: false,
      check: { providerId: "openai", verdict: "expired" },
    });
    expect(JSON.stringify(rejected.body)).not.toContain("sk-expired-key-123");
    expect(fakeCli.calls.length).toBe(callsBeforeRejected);

    // 3. PUT with valid key verifies first, imports via stdin (NEVER argv), removes old OpenAI key, preserves OAuth + OpenCode Go 2
    checkStatus = 200;
    checkBody = JSON.stringify({ data: [] });
    const newSecret = "sk-fresh-valid-openai-key-456";
    const savedOpenAI = await handle(
      req("PUT", "/api/v1/accounts/opencode/keys/openai", humanOperator, {
        apiKey: newSecret,
      }),
      deps,
    );
    expect(savedOpenAI.status).toBe(200);
    expect(savedOpenAI.body).toMatchObject({
      saved: true,
      credentialId: "cred_new_1",
      check: { providerId: "openai", verdict: "works" },
    });
    expect(JSON.stringify(savedOpenAI.body)).not.toContain(newSecret);

    const importCall = fakeCli.calls.find((c) => c.args[1] === "import");
    expect(importCall).toBeDefined();
    expect(importCall!.args.join(" ")).not.toContain(newSecret);
    expect(importCall!.stdin).toContain(newSecret);
    expect(importCall!.env.NEXUS_INTERNAL_SECRET).toBeUndefined();

    // Old OpenAI key replaced; opencode OAuth and opencode-go untouched
    expect(fakeCli.store.map((s) => s.id)).toEqual([
      "cred_existing_oauth_opencode",
      "cred_existing_go",
      "cred_new_1",
    ]);

    // 4. Adding an API key to `opencode` keeps its existing OAuth `device` credential intact
    const savedOpenCode = await handle(
      req("PUT", "/api/v1/accounts/opencode/keys/opencode", humanOperator, {
        apiKey: "oc-valid-key-789",
      }),
      deps,
    );
    expect(savedOpenCode.status).toBe(200);
    expect(fakeCli.store.filter((s) => s.integrationID === "opencode").map((s) => s.id)).toEqual([
      "cred_existing_oauth_opencode",
      "cred_new_2",
    ]);

    // 5. DELETE on `opencode` removes ONLY the API key, leaving the OAuth credential untouched
    const rmOpenCodeKey = await handle(
      req("DELETE", "/api/v1/accounts/opencode/keys/opencode", humanOperator),
      deps,
    );
    expect(rmOpenCodeKey.status).toBe(200);
    expect(rmOpenCodeKey.body).toMatchObject({
      removed: true,
      removedIds: ["cred_new_2"],
    });
    expect(fakeCli.store.filter((s) => s.integrationID === "opencode").map((s) => s.id)).toEqual([
      "cred_existing_oauth_opencode",
    ]);

    // 6. Calling DELETE again on `opencode` (now OAuth-only) refuses with 409 unless includeOAuth is set
    const rmOAuthBlocked = await handle(
      req("DELETE", "/api/v1/accounts/opencode/keys/opencode", humanOperator),
      deps,
    );
    expect(rmOAuthBlocked.status).toBe(409);

    // 7. DELETE on an unconfigured provider is idempotent (200 removed: false)
    const rmAbsent = await handle(
      req("DELETE", "/api/v1/accounts/opencode/keys/anthropic", humanOperator),
      deps,
    );
    expect(rmAbsent.status).toBe(200);
    expect(rmAbsent.body).toMatchObject({ removed: false, removedIds: [] });
  });

  it("enforces fail-closed auth and input validation on all OpenCode key routes", async () => {
    const fakeCli = createFakeOpenCodeCli();
    const manager = new OpenCodeKeyManager({
      resolveBinary: () => "/usr/bin/opencode",
      commandRunner: fakeCli.runner,
      fetchImpl: async () => new Response("{}", { status: 200 }),
    });
    const deps = makeDeps(manager);

    // Unauthenticated -> 401
    expect((await handle(req("GET", "/api/v1/accounts/opencode/keys"), deps)).status).toBe(401);
    expect(
      (
        await handle(
          req("POST", "/api/v1/accounts/opencode/keys/check", undefined, {
            providerId: "openai",
            apiKey: "sk-abc",
          }),
          deps,
        )
      ).status,
    ).toBe(401);

    // Agents (including privileged admin agents) denied on READ and MUTATIONS -> 403
    for (const agentCaller of [standardAgent, privilegedAgent]) {
      expect((await handle(req("GET", "/api/v1/accounts/opencode/keys", agentCaller), deps)).status).toBe(403);
      expect(
        (
          await handle(
            req("POST", "/api/v1/accounts/opencode/keys/check", agentCaller, {
              providerId: "openai",
              apiKey: "sk-abc",
            }),
            deps,
          )
        ).status,
      ).toBe(403);
      expect(
        (
          await handle(
            req("PUT", "/api/v1/accounts/opencode/keys/openai", agentCaller, { apiKey: "sk-abc" }),
            deps,
          )
        ).status,
      ).toBe(403);
      expect(
        (await handle(req("DELETE", "/api/v1/accounts/opencode/keys/openai", agentCaller), deps)).status,
      ).toBe(403);
    }

    // Read-only human (`accounts:read`) can list, cannot check/save/delete
    expect((await handle(req("GET", "/api/v1/accounts/opencode/keys", humanReader), deps)).status).toBe(200);
    expect(
      (
        await handle(
          req("PUT", "/api/v1/accounts/opencode/keys/openai", humanReader, { apiKey: "sk-abc" }),
          deps,
        )
      ).status,
    ).toBe(403);

    // Device principals cannot read or mutate local OpenCode API key configuration
    expect((await handle(req("GET", "/api/v1/accounts/opencode/keys", deviceCaller), deps)).status).toBe(403);
    expect(
      (
        await handle(
          req("POST", "/api/v1/accounts/opencode/keys/check", deviceCaller, {
            providerId: "openai",
            apiKey: "sk-abc",
          }),
          deps,
        )
      ).status,
    ).toBe(403);
    expect(
      (
        await handle(
          req("PUT", "/api/v1/accounts/opencode/keys/openai", deviceCaller, { apiKey: "sk-abc" }),
          deps,
        )
      ).status,
    ).toBe(403);
    expect(
      (await handle(req("DELETE", "/api/v1/accounts/opencode/keys/openai", deviceCaller), deps)).status,
    ).toBe(403);

    // Missing OpenCode binary -> 409 with structured opencode_not_installed code (never 404, which is reserved for missing routes)
    const missingBinManager = new OpenCodeKeyManager({
      resolveBinary: () => null,
      commandRunner: fakeCli.runner,
      fetchImpl: async () => new Response("{}", { status: 200 }),
    });
    const missingRes = await handle(
      req("GET", "/api/v1/accounts/opencode/keys", humanOperator),
      makeDeps(missingBinManager),
    );
    expect(missingRes.status).toBe(409);
    expect(missingRes.body).toMatchObject({
      error: {
        code: "opencode_not_installed",
        message: "OpenCode is not installed on this machine",
      },
    });

    // Invalid inputs -> 400 (header injection newline, unknown provider)
    expect(
      (
        await handle(
          req("POST", "/api/v1/accounts/opencode/keys/check", humanOperator, {
            providerId: "openai",
            apiKey: "sk-bad\r\nX-Injected: 1",
          }),
          deps,
        )
      ).status,
    ).toBe(400);
    expect(
      (
        await handle(
          req("PUT", "/api/v1/accounts/opencode/keys/not-a-provider", humanOperator, {
            apiKey: "sk-valid",
          }),
          deps,
        )
      ).status,
    ).toBe(400);
  });

  it("rejects malformed credential IDs from auth list before calling logout", async () => {
    const logoutCalls: string[][] = [];
    const runner: OpenCodeCommandRunner = async (opts) => {
      if (opts.args[0] === "auth" && opts.args[1] === "list") {
        return {
          code: 0,
          stdout: JSON.stringify([
            {
              id: "openai",
              name: "OpenAI",
              connections: [{ type: "credential", id: "--all", label: "OpenAI", method: "key" }],
            },
          ]),
          stderr: "",
        };
      }
      if (opts.args[0] === "auth" && opts.args[1] === "logout") {
        logoutCalls.push(opts.args);
      }
      return { code: 0, stdout: "", stderr: "" };
    };
    const manager = new OpenCodeKeyManager({
      resolveBinary: () => "/usr/bin/opencode",
      commandRunner: runner,
      fetchImpl: async () => new Response("{}", { status: 200 }),
    });
    await expect(manager.removeKey("openai")).rejects.toMatchObject({ name: "ValidationError" });
    expect(logoutCalls).toHaveLength(0);
  });

  it("discovers Windows OpenCode binaries across npm/Scoop/Chocolatey/LocalAppData and quotes .cmd paths with spaces", () => {
    // 1. Prefers native npm .exe over .cmd shim even when %APPDATA%\\npm is first on PATH
    const npmExe = "C:\\Users\\Test User\\AppData\\Roaming\\npm\\node_modules\\@opencode\\cli\\bin\\opencode.exe";
    const npmCmd = "C:\\Users\\Test User\\AppData\\Roaming\\npm\\opencode.cmd";
    const foundNpmExe = resolveOpenCodeBinary(
      {
        PATH: "C:\\Users\\Test User\\AppData\\Roaming\\npm;C:\\Windows\\System32",
        APPDATA: "C:\\Users\\Test User\\AppData\\Roaming",
        USERPROFILE: "C:\\Users\\Test User",
      },
      "win32",
      (p) => p === npmExe || p === npmCmd,
    );
    expect(foundNpmExe).toBe(npmExe);

    // 2. Discovers Scoop, Chocolatey, LocalAppData\\Programs\\opencode, and NEXUS_OPENCODE_BIN off PATH
    const scoopExe = "C:\\Users\\Test User\\scoop\\shims\\opencode.exe";
    expect(
      resolveOpenCodeBinary(
        { PATH: "C:\\Windows\\System32", USERPROFILE: "C:\\Users\\Test User" },
        "win32",
        (p) => p === scoopExe,
      ),
    ).toBe(scoopExe);

    const chocoExe = "C:\\ProgramData\\chocolatey\\bin\\opencode.exe";
    expect(
      resolveOpenCodeBinary(
        { PATH: "C:\\Windows\\System32", ProgramData: "C:\\ProgramData", USERPROFILE: "C:\\Users\\Test User" },
        "win32",
        (p) => p === chocoExe,
      ),
    ).toBe(chocoExe);

    const localProgramsExe = "C:\\Users\\Test User\\AppData\\Local\\Programs\\opencode\\opencode.exe";
    expect(
      resolveOpenCodeBinary(
        {
          PATH: "C:\\Windows\\System32",
          LOCALAPPDATA: "C:\\Users\\Test User\\AppData\\Local",
          USERPROFILE: "C:\\Users\\Test User",
        },
        "win32",
        (p) => p === localProgramsExe,
      ),
    ).toBe(localProgramsExe);

    const envOverride = "C:\\Custom Tools\\opencode\\opencode.exe";
    expect(
      resolveOpenCodeBinary(
        { PATH: "C:\\Windows\\System32", NEXUS_OPENCODE_BIN: envOverride },
        "win32",
        (p) => p === envOverride,
      ),
    ).toBe(envOverride);

    // 3. Falls back to .cmd when only .cmd exists, and quotes paths with spaces for cmd.exe /d /s /c
    const foundCmd = resolveOpenCodeBinary(
      {
        PATH: "C:\\Windows\\System32",
        APPDATA: "C:\\Users\\Test User\\AppData\\Roaming",
        USERPROFILE: "C:\\Users\\Test User",
      },
      "win32",
      (p) => p === npmCmd,
    );
    expect(foundCmd).toBe(npmCmd);

    const cmdSpec = buildOpenCodeSpawnSpec(npmCmd, ["auth", "list", "--format", "json", "--standalone"], "win32");
    expect(cmdSpec.command).toBe("cmd.exe");
    expect(cmdSpec.windowsVerbatimArguments).toBe(true);
    expect(cmdSpec.spawnArgs).toEqual([
      "/d",
      "/s",
      "/c",
      `""${npmCmd}" "auth" "list" "--format" "json" "--standalone""`,
    ]);

    const exeSpec = buildOpenCodeSpawnSpec(npmExe, ["auth", "list", "--standalone"], "win32");
    expect(exeSpec).toEqual({
      command: npmExe,
      spawnArgs: ["auth", "list", "--standalone"],
      windowsVerbatimArguments: false,
    });
  });

  it("integrates with the real local OpenCode CLI in an isolated temp home (opencode.db + legacy auth.json)", async () => {
    const realBin = resolveOpenCodeBinary(process.env);
    if (!realBin) {
      return;
    }

    const tmpHome = fs.mkdtempSync(path.join(os.tmpdir(), "nexus-opencode-keys-live-"));
    tempDirs.push(tmpHome);
    const xdgData = path.join(tmpHome, ".local", "share");
    const xdgConfig = path.join(tmpHome, ".config");
    const xdgCache = path.join(tmpHome, ".cache");
    const xdgState = path.join(tmpHome, ".local", "state");
    fs.mkdirSync(path.join(xdgData, "opencode"), { recursive: true, mode: 0o700 });
    fs.mkdirSync(xdgConfig, { recursive: true, mode: 0o700 });
    fs.mkdirSync(xdgCache, { recursive: true, mode: 0o700 });
    fs.mkdirSync(xdgState, { recursive: true, mode: 0o700 });

    // Seed a legacy auth.json entry to prove OpenCode's native CLI sees legacy entries too.
    const legacySecret = "sk-ant-legacy-test-sentinel-0001";
    fs.writeFileSync(
      path.join(xdgData, "opencode", "auth.json"),
      JSON.stringify({ anthropic: { type: "api", key: legacySecret } }),
      { mode: 0o600 },
    );

    const manager = new OpenCodeKeyManager({
      env: {
        PATH: `${path.dirname(realBin)}${path.delimiter}/usr/bin${path.delimiter}/bin`,
        HOME: tmpHome,
        XDG_DATA_HOME: xdgData,
        XDG_CONFIG_HOME: xdgConfig,
        XDG_CACHE_HOME: xdgCache,
        XDG_STATE_HOME: xdgState,
      },
      // Stub only the remote HTTP check so the test makes zero external network calls.
      fetchImpl: async () => new Response(JSON.stringify({ data: [] }), { status: 200 }),
    });

    const initial = await manager.listKeys();
    expect(JSON.stringify(initial)).not.toContain(legacySecret);
    expect(initial.providers.find((p) => p.providerId === "anthropic")?.hasApiKey).toBe(true);
    expect(initial.providers.find((p) => p.providerId === "openai")?.configured).toBe(false);

    // Save OpenAI key via real `opencode auth import --standalone` into isolated opencode.db
    const dummyOpenAI = "sk-openai-live-test-sentinel-0002";
    const saved = await manager.saveKey("openai", dummyOpenAI);
    expect(saved.saved).toBe(true);
    expect(JSON.stringify(saved)).not.toContain(dummyOpenAI);
    expect(saved.providers?.find((p) => p.providerId === "openai")?.hasApiKey).toBe(true);
    expect(saved.providers?.find((p) => p.providerId === "anthropic")?.hasApiKey).toBe(true);
    expect(fs.existsSync(path.join(xdgData, "opencode", "opencode.db"))).toBe(true);

    // Replace OpenAI key -> still exactly 1 OpenAI API key credential
    const dummyOpenAI2 = "sk-openai-live-test-sentinel-0003";
    const replaced = await manager.saveKey("openai", dummyOpenAI2);
    expect(replaced.saved).toBe(true);
    expect(JSON.stringify(replaced)).not.toContain(dummyOpenAI2);
    expect(replaced.providers?.find((p) => p.providerId === "openai")?.credentials).toHaveLength(1);

    // Remove OpenAI key -> OpenAI unconfigured, Anthropic still intact
    const removed = await manager.removeKey("openai");
    expect(removed.removed).toBe(true);
    expect(removed.providers.find((p) => p.providerId === "openai")?.configured).toBe(false);
    expect(removed.providers.find((p) => p.providerId === "anthropic")?.hasApiKey).toBe(true);
  }, 30_000);
});

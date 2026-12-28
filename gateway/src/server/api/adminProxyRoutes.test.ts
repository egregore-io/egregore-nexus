import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { createClient } from "@libsql/client";
import { afterEach, describe, expect, it, vi } from "vitest";
import { Kind, Locality, Tier } from "@shared/types";
import { initSchema } from "../conversation/store";
import { issueBearerToken } from "../identity/bearer";
import { makeDispatch } from "../httpApi/v1/$";
import { nexusLogsDbPath } from "../logging/nexusLogsDb";
import { migrateGatewayStore } from "../store/migrations";
import type { ApiDeps, ApiRequest } from "./http";
import { handle } from "./router";

const ADMIN_CALLER = { name: "operator", project: "default", sessionId: "s_operator" };

const tempDirs: string[] = [];

function makeTempNexusHome(): string {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "nexus-t1529-"));
  tempDirs.push(dir);
  return dir;
}

afterEach(() => {
  for (const dir of tempDirs.splice(0, tempDirs.length)) {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

function writeProxyConfig(
  home: string,
  extra: Record<string, unknown> = {},
  relDir = "proxy-state",
): void {
  const dir = path.join(home, relDir);
  fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
  fs.writeFileSync(
    path.join(dir, "proxy.json"),
    JSON.stringify({
      pluginInterface: "egregore.proxy.control.v1",
      grantId: "secret-grant-id-never-leak",
      manifestDigest: "secret-manifest-digest-never-leak",
      manifestPath: "/tmp/secret-manifest.json",
      controlKeyPath: "/tmp/secret-control.key",
      stateDirectory: "/tmp/secret-state-dir",
      daemonEndpointPath: "/tmp/secret-daemon-ipc.json",
      upstreams: {
        "anthropic.messages": { origin: "https://api.anthropic.com", basePath: "" },
        "openai.responses": { origin: "https://api.openai.com", basePath: "/v1" },
        "google.cloudcode": { origin: "https://cloudcode-pa.googleapis.com", basePath: "" },
        "openai.chat": { origin: "https://api.openai.com", basePath: "/v1" },
      },
      ...extra,
    }),
    { mode: 0o600 },
  );
  const pluginsDir = path.join(home, "plugins");
  fs.mkdirSync(pluginsDir, { recursive: true, mode: 0o700 });
  fs.writeFileSync(
    path.join(pluginsDir, "registry.json"),
    JSON.stringify({
      schemaVersion: 1,
      plugins: {
        "routing-plugin": {
          id: "routing-plugin",
          state: "enabled",
          stateDir: relDir,
          installDir: path.join(pluginsDir, "routing-plugin"),
          manifest: {
            schemaVersion: 2,
            id: "routing-plugin",
            package: "@egregore/nexus-proxy",
            version: "0.3.0",
            binary: "bin/nexus-proxy",
            stateDir: relDir,
            capabilities: ["proxy.routing"],
            storage: {
              prefix: "proxy_",
              ownedFiles: [
                {
                  file: "proxy.json",
                  format: "json",
                  mode: "0600",
                  purpose: "routing config",
                },
              ],
            },
          },
        },
      },
    }),
    { mode: 0o600 },
  );
}

function writeRouteRecord(
  home: string,
  subdir: string,
  fileName: string,
  record: Record<string, unknown>,
): void {
  const dir = path.join(home, "runtime", subdir);
  fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
  fs.writeFileSync(path.join(dir, fileName), JSON.stringify(record), { mode: 0o600 });
}

describe("GET /api/v1/admin/proxy/activity & /api/v1/admin/proxy/policy", () => {
  it("returns empty not_configured activity without creating logs.db when proxy has not run", async () => {
    const home = makeTempNexusHome();
    const nowMs = Date.UTC(2026, 11, 16, 12, 0, 0);
    const deps: ApiDeps = {
      db: vi.fn(),
      proxyNexusHome: home,
      now: () => nowMs,
    };

    const res = await handle(
      {
        method: "GET",
        path: "/api/v1/admin/proxy/activity",
        query: {},
        headers: {},
        caller: ADMIN_CALLER,
      },
      deps,
    );

    expect(res.status).toBe(200);
    const body = res.body as {
      windowHours: number;
      bucket: string;
      proxyStatus: string;
      requestsTotal: number;
      errorsTotal: number;
      points: Array<{ start: string; count: number; errors: number }>;
      routes: unknown[];
    };
    expect(body.windowHours).toBe(24);
    expect(body.bucket).toBe("30m");
    expect(body.proxyStatus).toBe("not_configured");
    expect(body.requestsTotal).toBe(0);
    expect(body.errorsTotal).toBe(0);
    expect(body.points).toHaveLength(48);
    expect(body.routes).toEqual([]);
    expect(fs.existsSync(nexusLogsDbPath(home))).toBe(false);

    // Idle zero-config supervised proxy (`runtime/proxy-supervisor/proxy.json`) reports configured.
    writeProxyConfig(home);
    const configuredRes = await handle(
      {
        method: "GET",
        path: "/api/v1/admin/proxy/activity",
        query: {},
        headers: {},
        caller: ADMIN_CALLER,
      },
      deps,
    );
    expect(configuredRes.status).toBe(200);
    expect((configuredRes.body as { proxyStatus: string }).proxyStatus).toBe("configured");
  });

  it("aggregates bucketed proxy traffic, active routes, spool drain, and enforces strict secret/symlink hygiene", async () => {
    const home = makeTempNexusHome();
    const nowMs = Date.UTC(2026, 11, 16, 12, 0, 0);
    writeProxyConfig(home);

    // Populate gateway-logs.jsonl with observed proxy requests and one upstream error.
    const logsDir = path.join(home, "logs");
    fs.mkdirSync(logsDir, { recursive: true, mode: 0o700 });
    const t1 = nowMs - 45 * 60_000; // 11:15 (bucket 46)
    const t2 = nowMs - 10 * 60_000; // 11:50 (bucket 47)
    const oldTs = nowMs - 26 * 60 * 60_000;
    const journalLines = [
      { v: 1, ts_ms: t1, ts: new Date(t1).toISOString(), level: "info", component: "proxy", event: "delivery.proxy.input_seen", summary: "summary", outcome: "ok", node: "local", agent: "a_claude", session_id: "s_claude" },
      { v: 1, ts_ms: t2, ts: new Date(t2).toISOString(), level: "info", component: "proxy", event: "delivery.proxy.input_seen", summary: "summary", outcome: "ok", node: "local", agent: "a_claude", session_id: "s_claude" },
      { v: 1, ts_ms: t2, ts: new Date(t2).toISOString(), level: "warn", component: "proxy", event: "delivery.proxy.error", summary: "summary", outcome: "fail", node: "local", agent: "a_claude", session_id: "s_claude" },
      // Out-of-window event (>24h ago) must be excluded.
      { v: 1, ts_ms: oldTs, ts: new Date(oldTs).toISOString(), level: "info", component: "proxy", event: "delivery.proxy.input_seen", summary: "summary", outcome: "ok", node: "local", agent: "a_claude", session_id: "s_claude" },
    ];
    fs.writeFileSync(
      path.join(logsDir, "gateway-log-journal.jsonl"),
      `${journalLines.map((rec) => JSON.stringify(rec)).join("\n")}\n`,
      { mode: 0o600 },
    );

    // Also drop one spooled Codex observation in spool-proxy.jsonl to confirm local fallback reads spool files.
    const t3 = nowMs - 5 * 60_000;
    fs.writeFileSync(
      path.join(logsDir, "spool-proxy.jsonl"),
      `${JSON.stringify({
        v: 1,
        ts_ms: t3,
        ts: new Date(t3).toISOString(),
        level: "info",
        component: "proxy",
        event: "delivery.proxy.input_seen",
        summary: "codex input seen",
        outcome: "ok",
        node: "local",
        agent: "a_codex",
        session_id: "s_codex",
      })}\n`,
      { mode: 0o600 },
    );

    // Persisted route files with sensitive fields that must NEVER appear in the response.
    writeRouteRecord(home, "claude-proxy-routes", "c1.json", {
      instanceId: "inst_secret_1",
      bindingId: "bind_secret_1",
      agentId: "a_claude",
      sessionId: "s_claude",
      runtimeId: "rt_claude",
      accountRef: "acc_claude_work",
      routeToken: "route_token_secret_never_leak_claude",
      baseUrl: "http://127.0.0.1:41999/a/route_token_secret_never_leak_claude/claude",
      firstRequestWitnessId: "wit_1",
    });
    writeRouteRecord(home, "codex-proxy-routes", "x1.json", {
      instanceId: "inst_secret_2",
      bindingId: "bind_secret_2",
      agentId: "a_codex",
      sessionId: "s_codex",
      runtimeId: "rt_codex",
      accountRef: "acc_codex_studio",
      routeToken: "route_token_secret_never_leak_codex",
      baseUrl: "http://127.0.0.1:41999/a/route_token_secret_never_leak_codex/codex/v1",
      firstRequestWitnessId: null,
    });

    // Symlinked route file must be ignored cleanly.
    const targetOutside = path.join(home, "outside.json");
    fs.writeFileSync(
      targetOutside,
      JSON.stringify({ agentId: "a_symlink", sessionId: "s_symlink" }),
      { mode: 0o600 },
    );
    fs.symlinkSync(
      targetOutside,
      path.join(home, "runtime", "claude-proxy-routes", "symlink.json"),
    );

    const deps: ApiDeps = {
      db: vi.fn(),
      proxyNexusHome: home,
      now: () => nowMs,
      nowStore: {
        bootstrapping: false,
        hydrated: true,
        waitUntilHydrated: async () => undefined,
        getMembers: () => [
          { agentId: "a_claude", sessionId: "s_claude", name: "triage", remote: false },
          { agentId: "a_codex", sessionId: "s_codex", name: "timber", remote: false },
        ],
        getRuntimes: () => [
          {
            runtimeId: "rt_claude",
            agentId: "a_claude",
            name: "triage",
            harness: "claude",
            active: true,
            stoppedAt: null,
            startedAt: nowMs - 60 * 60_000,
            remote: false,
          },
          {
            runtimeId: "rt_codex_other",
            agentId: "a_codex",
            name: "timber",
            harness: "codex",
            active: true,
            stoppedAt: null,
            startedAt: nowMs - 30 * 60_000,
            remote: false,
          },
        ],
      } as unknown as ApiDeps["nowStore"],
    };

    const res = await handle(
      {
        method: "GET",
        path: "/api/v1/admin/proxy/activity",
        query: { windowHours: "24", bucket: "30m" },
        headers: {},
        caller: ADMIN_CALLER,
      },
      deps,
    );

    expect(res.status).toBe(200);
    const body = res.body as {
      proxyStatus: string;
      requestsTotal: number;
      errorsTotal: number;
      points: Array<{ start: string; count: number; errors: number }>;
      routes: Array<Record<string, unknown>>;
    };
    expect(body.proxyStatus).toBe("active");
    expect(body.requestsTotal).toBe(3);
    expect(body.errorsTotal).toBe(1);
    expect(body.points).toHaveLength(48);
    expect(body.points[46]!.count).toBe(1);
    expect(body.points[47]!.count).toBe(2);
    expect(body.points[47]!.errors).toBe(1);

    expect(body.routes).toHaveLength(2);
    expect(body.routes.map((r) => r.sessionId)).toEqual(["s_claude", "s_codex"]);
    expect(body.routes[0]).toMatchObject({
      sessionId: "s_claude",
      agentId: "a_claude",
      agentName: "triage",
      harness: "claude",
      accountRef: "acc_claude_work",
      active: true,
      witnessed: true,
      requestCount: 2,
      errorCount: 1,
    });
    expect(body.routes[1]).toMatchObject({
      sessionId: "s_codex",
      agentId: "a_codex",
      agentName: "timber",
      harness: "codex",
      accountRef: "acc_codex_studio",
      active: true,
      witnessed: true,
      requestCount: 1,
      errorCount: 0,
    });

    // Secret & symlink hygiene verification.
    const serialized = JSON.stringify(body);
    expect(serialized).not.toContain("route_token_secret_never_leak");
    expect(serialized).not.toContain("secret-control.key");
    expect(serialized).not.toContain("secret-grant-id");
    expect(serialized).not.toContain("s_symlink");

    // Agent filter returns only that agent's traffic & routes.
    const filtered = await handle(
      {
        method: "GET",
        path: "/api/v1/admin/proxy/activity",
        query: { agentId: "a_codex", bucket: "1h", windowHours: "6" },
        headers: {},
        caller: ADMIN_CALLER,
      },
      deps,
    );
    expect(filtered.status).toBe(200);
    const filteredBody = filtered.body as {
      windowHours: number;
      bucket: string;
      requestsTotal: number;
      errorsTotal: number;
      points: unknown[];
      routes: Array<{ sessionId: string }>;
    };
    expect(filteredBody.windowHours).toBe(6);
    expect(filteredBody.bucket).toBe("1h");
    expect(filteredBody.points).toHaveLength(6);
    expect(filteredBody.requestsTotal).toBe(1);
    expect(filteredBody.errorsTotal).toBe(0);
    expect(filteredBody.routes.map((r) => r.sessionId)).toEqual(["s_codex"]);

    // Invalid bucket returns 400.
    const badBucket = await handle(
      {
        method: "GET",
        path: "/api/v1/admin/proxy/activity",
        query: { bucket: "2m" },
        headers: {},
        caller: ADMIN_CALLER,
      },
      deps,
    );
    expect(badBucket.status).toBe(400);
  });

  it("reports effective proxy policy, per-harness modes, and configured protocols without leaking paths or secrets", async () => {
    const home = makeTempNexusHome();
    writeProxyConfig(home);

    const autoRes = await handle(
      {
        method: "GET",
        path: "/api/v1/admin/proxy/policy",
        query: {},
        headers: {},
        caller: ADMIN_CALLER,
      },
      {
        db: vi.fn(),
        proxyNexusHome: home,
        proxyEnv: {
          NEXUS_PROXY_CLAUDE_ENABLED: "1",
          NEXUS_PROXY_CODEX_ENABLED: "0",
        },
      },
    );

    expect(autoRes.status).toBe(200);
    const autoBody = autoRes.body as {
      mode: string;
      fallbackMode: string;
      proxyConfigured: boolean;
      configuredProtocols: string[];
      workspaceTools: { mode: string; summary: string };
      accountRouting: { mode: string; summary: string; immutablePerSession: boolean };
      secretRedaction: { enabled: boolean; bodyFreeTelemetry: boolean };
      harnesses: Array<{ harness: string; mode: string }>;
      rules: Array<{ id: string; readOnly: boolean }>;
    };
    expect(autoBody.mode).toBe("auto");
    expect(autoBody.fallbackMode).toBe("direct_on_unavailable");
    expect(autoBody.proxyConfigured).toBe(true);
    expect(autoBody.configuredProtocols).toEqual([
      "anthropic.messages",
      "google.cloudcode",
      "openai.chat",
      "openai.responses",
    ]);
    expect(autoBody.workspaceTools).toEqual({ mode: "local", summary: "Handled locally" });
    expect(autoBody.accountRouting).toEqual({
      mode: "bound_at_launch",
      summary: "Bound at launch",
      immutablePerSession: true,
    });
    expect(autoBody.secretRedaction).toEqual({ enabled: true, bodyFreeTelemetry: true });
    expect(autoBody.harnesses.find((h) => h.harness === "claude")?.mode).toBe("strict");
    expect(autoBody.harnesses.find((h) => h.harness === "codex")?.mode).toBe("disabled");
    expect(autoBody.harnesses.find((h) => h.harness === "antigravity")?.mode).toBe("auto");
    expect(autoBody.rules.length).toBeGreaterThanOrEqual(4);
    expect(autoBody.rules.every((r) => r.readOnly === true)).toBe(true);

    const serialized = JSON.stringify(autoBody);
    expect(serialized).not.toContain("secret-control.key");
    expect(serialized).not.toContain("secret-grant-id");
    expect(serialized).not.toContain("secret-manifest-digest");

    // Global kill switch disables all harnesses.
    const disabledRes = await handle(
      {
        method: "GET",
        path: "/api/v1/admin/proxy/policy",
        query: {},
        headers: {},
        caller: ADMIN_CALLER,
      },
      {
        db: vi.fn(),
        proxyNexusHome: home,
        proxyEnv: { NEXUS_PROXY_ENABLED: "0", NEXUS_PROXY_CLAUDE_ENABLED: "1" },
      },
    );
    expect(disabledRes.status).toBe(200);
    const disabledBody = disabledRes.body as {
      mode: string;
      fallbackMode: string;
      harnesses: Array<{ mode: string }>;
    };
    expect(disabledBody.mode).toBe("disabled");
    expect(disabledBody.fallbackMode).toBe("disabled");
    expect(disabledBody.harnesses.every((h) => h.mode === "disabled")).toBe(true);

    // Global strict mode sets fail_closed.
    const strictRes = await handle(
      {
        method: "GET",
        path: "/api/v1/admin/proxy/policy",
        query: {},
        headers: {},
        caller: ADMIN_CALLER,
      },
      {
        db: vi.fn(),
        proxyNexusHome: home,
        proxyEnv: { NEXUS_PROXY_STRICT: "1" },
      },
    );
    expect(strictRes.status).toBe(200);
    const strictBody = strictRes.body as { mode: string; fallbackMode: string };
    expect(strictBody.mode).toBe("strict");
    expect(strictBody.fallbackMode).toBe("fail_closed");
  });

  it("refuses device principal callers with 403 on both proxy endpoints", async () => {
    const home = makeTempNexusHome();
    const deviceCaller = {
      name: "device-1",
      project: "default",
      sessionId: "s_dev",
      devicePrincipal: {
        deviceId: "d1",
        ownerHumanId: "h1",
        scopes: ["agent.read"],
        resources: {
          agentIds: [],
          denyAgentIds: [],
          threadIds: [],
          denyThreadIds: [],
          projectIds: [],
        },
      },
    } as unknown as ApiRequest["caller"];

    for (const p of ["/api/v1/admin/proxy/activity", "/api/v1/admin/proxy/policy"]) {
      const res = await handle(
        { method: "GET", path: p, query: {}, headers: {}, caller: deviceCaller },
        { db: vi.fn(), proxyNexusHome: home },
      );
      expect(res.status).toBe(403);
    }
  });

  it("requires admin:* at the /api/v1/$ chokepoint (403 for message:read agent token, 200 for admin token)", async () => {
    const home = makeTempNexusHome();
    writeProxyConfig(home);
    const db = createClient({ url: ":memory:" });
    await initSchema(db);
    const canonicalDb = createClient({ url: ":memory:" });
    await migrateGatewayStore(canonicalDb);

    let id = 0;
    const tokenDeps = {
      db,
      now: () => Date.now(),
      genId: () => `t1529_${++id}`,
      randomSecret: (prefix: string) => `${prefix}_secret_${++id}`,
    };
    const agentToken = await issueBearerToken(
      {
        actor: {
          name: "worker-agent",
          project: "default",
          kind: Kind.Agent,
          locality: Locality.Local,
          tier: Tier.Agent,
          scopes: ["message:read"],
        },
        scopes: ["message:read"],
      },
      tokenDeps,
    );
    const adminToken = await issueBearerToken(
      {
        actor: {
          name: "operator-admin",
          project: "default",
          kind: Kind.Human,
          locality: Locality.Local,
          tier: Tier.Admin,
          scopes: ["admin:*"],
        },
        scopes: ["admin:*"],
      },
      tokenDeps,
    );

    const dispatch = makeDispatch({
      db: async () => db,
      canonicalDb: () => canonicalDb,
      authMode: "remote",
      proxyNexusHome: home,
      proxyEnv: {},
    });

    for (const endpoint of ["/api/v1/admin/proxy/activity", "/api/v1/admin/proxy/policy"]) {
      const denied = await dispatch(
        new Request(`http://localhost${endpoint}`, {
          method: "GET",
          headers: { authorization: `Bearer ${agentToken.accessToken}` },
        }),
      );
      expect(denied.status).toBe(403);

      const allowed = await dispatch(
        new Request(`http://localhost${endpoint}`, {
          method: "GET",
          headers: { authorization: `Bearer ${adminToken.accessToken}` },
        }),
      );
      expect(allowed.status).toBe(200);
    }
  });
});

// @vitest-environment node
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { inspectProxyConfig, queryAdminProxyActivity } from "./adminProxy";

const tempDirs: string[] = [];

function makeTempHome(): string {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "nexus-admin-proxy-"));
  tempDirs.push(dir);
  fs.mkdirSync(path.join(dir, "plugins"), { recursive: true });
  return dir;
}

afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop()!;
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

describe("inspectProxyConfig (manifest v2 ownedFiles & fail-closed stateDir)", () => {
  it("reads manifest v2 Array<{file,...}> ownedFiles inside plugin stateDir", () => {
    const home = makeTempHome();
    fs.mkdirSync(path.join(home, "proxy-state"), { recursive: true });
    fs.writeFileSync(
      path.join(home, "proxy-state", "routing.json"),
      JSON.stringify({
        upstreams: {
          "anthropic.messages": { baseUrl: "https://api.anthropic.com" },
          "openai.responses": { baseUrl: "https://api.openai.com" },
          unknown_proto: { baseUrl: "https://example.com" },
        },
      }),
    );
    fs.writeFileSync(
      path.join(home, "plugins", "registry.json"),
      JSON.stringify({
        schemaVersion: 1,
        plugins: {
          "routing-plugin": {
            id: "routing-plugin",
            state: "enabled",
            stateDir: "proxy-state",
            installDir: path.join(home, "plugins", "routing-plugin"),
            manifest: {
              schemaVersion: 2,
              id: "routing-plugin",
              package: "@egregore/nexus-proxy",
              version: "0.3.0",
              binary: "bin/nexus-proxy",
              stateDir: "proxy-state",
              capabilities: ["proxy.routing"],
              storage: {
                prefix: "proxy_",
                ownedFiles: [
                  {
                    file: "routing.json",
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
    );

    expect(inspectProxyConfig(home)).toEqual({
      configured: true,
      configuredProtocols: ["anthropic.messages", "openai.responses"],
    });
  });

  it("fails closed (configured: false) when stateDir is null even if a directory matching plugin id exists", () => {
    const home = makeTempHome();
    // Create a directory named after the plugin id to prove we never fall back to record.id.
    fs.mkdirSync(path.join(home, "routing-plugin"), { recursive: true });
    fs.writeFileSync(
      path.join(home, "routing-plugin", "routing.json"),
      JSON.stringify({ upstreams: { anthropic: {} } }),
    );
    fs.writeFileSync(
      path.join(home, "plugins", "registry.json"),
      JSON.stringify({
        schemaVersion: 1,
        plugins: {
          "routing-plugin": {
            id: "routing-plugin",
            state: "enabled",
            stateDir: null,
            installDir: path.join(home, "plugins", "routing-plugin"),
            manifest: {
              schemaVersion: 2,
              id: "routing-plugin",
              package: "@egregore/nexus-proxy",
              version: "0.3.0",
              binary: "bin/nexus-proxy",
              stateDir: null,
              capabilities: ["proxy.routing"],
              storage: {
                prefix: "proxy_",
                ownedFiles: [
                  {
                    file: "routing.json",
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
    );

    expect(inspectProxyConfig(home)).toEqual({
      configured: false,
      configuredProtocols: [],
    });
  });

  it("fails closed (configured: false) when no owned JSON file exists or ownedFiles uses traversal/invalid entries", () => {
    const home = makeTempHome();
    fs.mkdirSync(path.join(home, "proxy-state"), { recursive: true });
    fs.writeFileSync(path.join(home, "escape.json"), JSON.stringify({ upstreams: { anthropic: {} } }));
    fs.writeFileSync(
      path.join(home, "plugins", "registry.json"),
      JSON.stringify({
        schemaVersion: 1,
        plugins: {
          "routing-plugin": {
            id: "routing-plugin",
            state: "enabled",
            stateDir: "proxy-state",
            installDir: path.join(home, "plugins", "routing-plugin"),
            manifest: {
              schemaVersion: 2,
              id: "routing-plugin",
              package: "@egregore/nexus-proxy",
              version: "0.3.0",
              binary: "bin/nexus-proxy",
              stateDir: "proxy-state",
              capabilities: ["proxy.routing"],
              storage: {
                prefix: "proxy_",
                ownedFiles: [
                  { file: "../escape.json", format: "json", mode: "0600", purpose: "bad" },
                  { file: "missing.json", format: "json", mode: "0600", purpose: "missing" },
                ],
              },
            },
          },
        },
      }),
    );

    expect(inspectProxyConfig(home)).toEqual({
      configured: false,
      configuredProtocols: [],
    });
  });

  it("fails closed (configured: false) when stateDir is a symlink", () => {
    const home = makeTempHome();
    const targetDir = fs.mkdtempSync(path.join(os.tmpdir(), "nexus-proxy-symlink-target-"));
    tempDirs.push(targetDir);
    fs.writeFileSync(
      path.join(targetDir, "routing.json"),
      JSON.stringify({ upstreams: { anthropic: {} } }),
    );
    fs.symlinkSync(targetDir, path.join(home, "proxy-link"));
    fs.writeFileSync(
      path.join(home, "plugins", "registry.json"),
      JSON.stringify({
        schemaVersion: 1,
        plugins: {
          "routing-plugin": {
            id: "routing-plugin",
            state: "enabled",
            stateDir: "proxy-link",
            installDir: path.join(home, "plugins", "routing-plugin"),
            manifest: {
              schemaVersion: 2,
              id: "routing-plugin",
              package: "@egregore/nexus-proxy",
              version: "0.3.0",
              binary: "bin/nexus-proxy",
              stateDir: "proxy-link",
              capabilities: ["proxy.routing"],
              storage: {
                prefix: "proxy_",
                ownedFiles: [
                  { file: "routing.json", format: "json", mode: "0600", purpose: "routing config" },
                ],
              },
            },
          },
        },
      }),
    );

    expect(inspectProxyConfig(home)).toEqual({
      configured: false,
      configuredProtocols: [],
    });
  });

  it("queries daemon traffic via local.logs.query even after Rust spool files have been drained and removed", async () => {
    const home = makeTempHome();
    const nowMs = Date.UTC(2026, 11, 20, 12, 0, 0);
    // Notice: no gateway-logs.jsonl and no spool-*.jsonl exist on disk (post-Rust-drain state).
    const queries: Array<{ events?: readonly string[]; sinceMs?: number; untilMs?: number }> = [];
    const activity = await queryAdminProxyActivity({
      nexusHome: home,
      windowHours: 2,
      bucket: "30m",
      nowMs,
      queryLogs: async (query) => {
        queries.push({ events: query.events, sinceMs: query.sinceMs, untilMs: query.untilMs });
        return [
          {
            id: 101,
            ts_ms: nowMs - 20 * 60_000,
            level: "info",
            component: "proxy",
            event: "delivery.proxy.input_seen",
            agent: "a_alpha",
            session_id: "s_alpha",
            trace_id: null,
            client_message_id: null,
            outcome: "ok",
            duration_ms: 12,
            fields_json: "{}",
            raw_json: null,
          },
          {
            id: 102,
            ts_ms: nowMs - 10 * 60_000,
            level: "error",
            component: "proxy",
            event: "delivery.proxy.error",
            agent: "a_alpha",
            session_id: "s_alpha",
            trace_id: null,
            client_message_id: null,
            outcome: "error",
            duration_ms: 45,
            fields_json: "{}",
            raw_json: null,
          },
        ];
      },
      runtimes: [
        { runtimeId: "r_alpha", sessionId: "s_alpha", agentId: "a_alpha", name: "Alpha", harness: "claude", active: true },
      ],
      members: [{ agentId: "a_alpha", sessionId: "s_alpha", name: "Alpha" }],
    });

    expect(queries).toHaveLength(1);
    expect(queries[0]?.events).toEqual(["delivery.proxy.input_seen", "delivery.proxy.error"]);
    expect(activity.requestsTotal).toBe(1);
    expect(activity.errorsTotal).toBe(1);
    expect(activity.routes.find((r) => r.sessionId === "s_alpha")).toMatchObject({
      requestCount: 1,
      errorCount: 1,
      witnessed: true,
    });
  });

  it("paginates ORDER BY ts_ms ASC, id ASC without double-counting backdated IDs or skipping same-ms ties", async () => {
    const home = makeTempHome();
    const nowMs = Date.UTC(2026, 11, 20, 12, 0, 0);
    const startMs = nowMs - 2 * 60 * 60_000;

    // Reproduce exact backdated-ID scenario: 2001 unique rows where id=2001 has an earlier ts_ms
    // than id=2000, plus a lower-ID row (id=50) at a later ts_ms, matching logs_db.rs ordering.
    const allRows: Array<{ id: number; ts_ms: number; event: string; agent: string; session_id: string }> = [];
    for (let id = 1; id <= 2000; id += 1) {
      allRows.push({
        id,
        ts_ms: startMs + 10_000 + id * 10,
        event: "delivery.proxy.input_seen",
        agent: "a_alpha",
        session_id: "s_alpha",
      });
    }
    // Backdated id=2001 lands BEFORE id=1 in ORDER BY ts_ms ASC, id ASC.
    allRows.push({
      id: 2001,
      ts_ms: startMs + 5_000,
      event: "delivery.proxy.input_seen",
      agent: "a_alpha",
      session_id: "s_alpha",
    });

    const simulateLogsDbQuery = async (query: {
      sinceMs?: number;
      untilMs?: number;
      afterId?: number;
      limit?: number;
    }) => {
      const filtered = allRows
        .filter((r) =>
          (query.sinceMs === undefined || r.ts_ms >= query.sinceMs)
          && (query.untilMs === undefined || r.ts_ms <= query.untilMs)
          && (query.afterId === undefined || r.id > query.afterId),
        )
        .sort((a, b) => (a.ts_ms - b.ts_ms) || (a.id - b.id));
      return filtered.slice(0, query.limit ?? 2000);
    };

    const activity = await queryAdminProxyActivity({
      nexusHome: home,
      windowHours: 2,
      bucket: "30m",
      nowMs,
      queryLogs: simulateLogsDbQuery,
    });
    expect(activity.requestsTotal).toBe(2001);

    // Same-millisecond burst >2000 rows plus a later timestamp with smaller id:
    const burstRows: Array<{ id: number; ts_ms: number; event: string; agent: string; session_id: string }> = [];
    const burstTs = startMs + 50_000;
    for (let id = 100; id < 2200; id += 1) {
      burstRows.push({
        id,
        ts_ms: burstTs,
        event: "delivery.proxy.input_seen",
        agent: "a_alpha",
        session_id: "s_alpha",
      });
    }
    // Later timestamp with smaller id=5 MUST NOT be skipped after draining the burst at burstTs!
    burstRows.push({
      id: 5,
      ts_ms: burstTs + 1,
      event: "delivery.proxy.input_seen",
      agent: "a_alpha",
      session_id: "s_alpha",
    });

    const burstActivity = await queryAdminProxyActivity({
      nexusHome: home,
      windowHours: 2,
      bucket: "30m",
      nowMs,
      queryLogs: async (query) => {
        const filtered = burstRows
          .filter((r) =>
            (query.sinceMs === undefined || r.ts_ms >= query.sinceMs)
            && (query.untilMs === undefined || r.ts_ms <= query.untilMs)
            && (query.afterId === undefined || r.id > query.afterId),
          )
          .sort((a, b) => (a.ts_ms - b.ts_ms) || (a.id - b.id));
        return filtered.slice(0, query.limit ?? 2000);
      },
    });
    expect(burstActivity.requestsTotal).toBe(2101);
  });
});

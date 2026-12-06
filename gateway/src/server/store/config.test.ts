import { join } from "node:path";
import { describe, expect, it } from "vitest";

import {
  GatewayStoreConfigError,
  MAX_NODE_TIMER_DELAY_MS,
  gatewayAcpContextAliasesEnabled,
  gatewayProjectionRetentionConfig,
  gatewayStoreConfig,
  parseLocalGatewayStoreUrl,
  validateBoundedTimerDelayMs,
} from "./config";

describe("ACP context alias flag", () => {
  it("defaults off and enables only on the exact opt-in value", () => {
    expect(gatewayAcpContextAliasesEnabled({})).toBe(false);
    for (const value of ["", "0", "true", "yes", "on", " 2 ", "11"]) {
      expect(gatewayAcpContextAliasesEnabled({ NEXUS_ACP_CONTEXT_ALIASES: value })).toBe(false);
    }
    expect(gatewayAcpContextAliasesEnabled({ NEXUS_ACP_CONTEXT_ALIASES: "1" })).toBe(true);
  });
});

describe("Gateway canonical store configuration", () => {
  it("defaults to a local Gateway-owned database", () => {
    expect(gatewayStoreConfig({}, "/home/test")).toEqual({
      url: `file:${join("/home/test", ".nexus", "gateway.db")}`,
    });
  });

  it("derives gateway.db from NEXUS_HOME when explicit DB variables are unset", () => {
    expect(gatewayStoreConfig({ NEXUS_HOME: "/tmp/isolated-nexus" }, "/home/test")).toEqual({
      url: `file:${join("/tmp/isolated-nexus", "gateway.db")}`,
    });
    expect(gatewayStoreConfig({ NEXUS_HOME: "~/alt-nexus" }, "/home/test")).toEqual({
      url: `file:${join("/home/test", "alt-nexus", "gateway.db")}`,
    });
    expect(gatewayStoreConfig({ NEXUS_HOME: "   " }, "/home/test")).toEqual({
      url: `file:${join("/home/test", ".nexus", "gateway.db")}`,
    });
  });

  it("prefers NEXUS_GATEWAY_DB over NEXUS_HOME and the deprecated webconsole alias", () => {
    expect(
      gatewayStoreConfig(
        {
          NEXUS_HOME: "/tmp/isolated-nexus",
          NEXUS_GATEWAY_DB: "file:/tmp/gateway.db",
          NEXUS_WEBCONSOLE_DB: "file:/tmp/legacy.db",
        },
        "/home/test",
      ),
    ).toEqual({ url: "file:/tmp/gateway.db" });
  });

  it("accepts the deprecated local alias only when the canonical variable is unset", () => {
    expect(
      gatewayStoreConfig(
        {
          NEXUS_HOME: "/tmp/isolated-nexus",
          NEXUS_WEBCONSOLE_DB: "file:~/.nexus/legacy.db",
        },
        "/home/test",
      ),
    ).toEqual({ url: `file:${join("/home/test", ".nexus", "legacy.db")}` });
  });

  it.each(["libsql://remote.invalid", "http://127.0.0.1:4141", "https://db.invalid"])(
    "rejects non-local database URL %s",
    (url) => {
      expect(() => gatewayStoreConfig({ NEXUS_GATEWAY_DB: url }, "/home/test")).toThrow(
        GatewayStoreConfigError,
      );
    },
  );

  it("does not let daemon database variables select the Gateway store", () => {
    expect(
      gatewayStoreConfig(
        {
          NEXUS_DB_URL: "http://attacker.invalid:4141",
          NEXUS_DB_PATH: "/tmp/nexus.db",
        },
        "/home/test",
      ),
    ).toEqual({ url: `file:${join("/home/test", ".nexus", "gateway.db")}` });
  });

  it("parses local file URLs with single-pass percent decoding matching libSQL", () => {
    expect(parseLocalGatewayStoreUrl("file:/home/test/%2enexus/gateway.db")).toEqual({
      kind: "file",
      path: "/home/test/.nexus/gateway.db",
    });
    expect(parseLocalGatewayStoreUrl("FILE:%2fhome%2ftest%2f%2enexus%2fgateway.db")).toEqual({
      kind: "file",
      path: "/home/test/.nexus/gateway.db",
    });
    expect(parseLocalGatewayStoreUrl("file://%6cocalhost/home/test/%2enexus/gateway.db")).toEqual({
      kind: "file",
      path: "/home/test/.nexus/gateway.db",
    });
    expect(parseLocalGatewayStoreUrl("file:/tmp/dir%2520literal/gateway.db")).toEqual({
      kind: "file",
      path: "/tmp/dir%20literal/gateway.db",
    });
    expect(parseLocalGatewayStoreUrl("file:/home/test/%252enexus/gateway.db")).toEqual({
      kind: "file",
      path: "/home/test/%2enexus/gateway.db",
    });
    expect(parseLocalGatewayStoreUrl(":memory:")).toEqual({ kind: "memory" });
    expect(parseLocalGatewayStoreUrl("file::memory:?cache=shared")).toEqual({ kind: "memory" });
  });

  it.each([
    "file:",
    "file://localhost",
    "file:/tmp/bad%ZZ/gateway.db",
    "file:/tmp/trunc%2/gateway.db",
    "file:/tmp/nul%00/gateway.db",
    "file:/tmp/gateway.db#frag",
    "file:/tmp/gateway.db?mode=rwc",
    "file:/tmp/gateway.db?tls=2",
    "file::memory:?cache=invalid",
    "file://remote.invalid/tmp/gateway.db",
    "file://user@localhost/tmp/gateway.db",
    "file://localhost:8080/tmp/gateway.db",
  ])("fails closed on malformed or unsupported local URL %s", (url) => {
    expect(() => parseLocalGatewayStoreUrl(url)).toThrow(GatewayStoreConfigError);
    expect(() => gatewayStoreConfig({ NEXUS_GATEWAY_DB: url }, "/home/test")).toThrow(
      GatewayStoreConfigError,
    );
  });
});

describe("Gateway projection retention configuration", () => {
  it("provides validated bounded defaults", () => {
    expect(gatewayProjectionRetentionConfig({})).toEqual({
      retentionDays: 7,
      retentionMs: 7 * 24 * 60 * 60 * 1000,
      maxRows: 100_000,
      maxBytes: 256 * 1024 * 1024,
      pruneIntervalMs: 300_000,
      pruneBatchSize: 500,
      pruneBatchYieldMs: 25,
      pruneMaxBatchesPerPass: 20,
      vacuumBatchPages: 256,
      vacuumMaxBatchesPerPass: 16,
    });
  });

  it("supports explicit env overrides including NEXUS_GATEWAY_PROJECTION_RETENTION_MS", () => {
    expect(
      gatewayProjectionRetentionConfig({
        NEXUS_GATEWAY_PROJECTION_RETENTION_DAYS: "14",
        NEXUS_GATEWAY_PROJECTION_RETENTION_MS: "5000",
        NEXUS_GATEWAY_PROJECTION_MAX_ROWS: "2500",
        NEXUS_GATEWAY_PROJECTION_MAX_MB: "64",
        NEXUS_GATEWAY_PROJECTION_PRUNE_INTERVAL_MS: "15000",
      }),
    ).toMatchObject({
      retentionDays: 14,
      retentionMs: 5000,
      maxRows: 2500,
      maxBytes: 64 * 1024 * 1024,
      pruneIntervalMs: 15000,
    });
  });

  it.each([
    ["NEXUS_GATEWAY_PROJECTION_RETENTION_DAYS", "0"],
    ["NEXUS_GATEWAY_PROJECTION_RETENTION_DAYS", "104249992"],
    ["NEXUS_GATEWAY_PROJECTION_RETENTION_MS", "-1"],
    ["NEXUS_GATEWAY_PROJECTION_MAX_ROWS", "1.5"],
    ["NEXUS_GATEWAY_PROJECTION_MAX_MB", "abc"],
    ["NEXUS_GATEWAY_PROJECTION_MAX_MB", "8589934592"],
    ["NEXUS_GATEWAY_PROJECTION_PRUNE_INTERVAL_MS", "0"],
    ["NEXUS_GATEWAY_PROJECTION_PRUNE_INTERVAL_MS", String(MAX_NODE_TIMER_DELAY_MS + 1)],
  ])("rejects invalid %s=%s", (key, value) => {
    expect(() => gatewayProjectionRetentionConfig({ [key]: value })).toThrow(
      GatewayStoreConfigError,
    );
  });

  it("validates bounded Node timer delays against 32-bit signed max", () => {
    expect(validateBoundedTimerDelayMs("pruneIntervalMs", MAX_NODE_TIMER_DELAY_MS)).toBe(
      MAX_NODE_TIMER_DELAY_MS,
    );
    expect(validateBoundedTimerDelayMs("yieldMs", 0, { allowZero: true })).toBe(0);
    expect(() => validateBoundedTimerDelayMs("yieldMs", -1, { allowZero: true })).toThrow(
      GatewayStoreConfigError,
    );
    expect(() => validateBoundedTimerDelayMs("yieldMs", 1.5, { allowZero: true })).toThrow(
      GatewayStoreConfigError,
    );
    expect(() =>
      validateBoundedTimerDelayMs("pruneIntervalMs", MAX_NODE_TIMER_DELAY_MS + 1),
    ).toThrow(GatewayStoreConfigError);
  });
});

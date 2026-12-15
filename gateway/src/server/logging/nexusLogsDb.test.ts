import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it } from "vitest";

import {
  closeNexusLogsDbForTest,
  currentTraceId,
  drainSpoolsIntoLogsDb,
  emitGatewayLog,
  eventMatchesGlob,
  extractOrMintTraceId,
  handleLogsCatalogHttp,
  handleLogsHttpQuery,
  parseTimeSpec,
  queryNexusLogs,
  scrubSecrets,
  truncateStderrTail,
  withTraceContext,
} from "./nexusLogsDb";
import { PersistentProcessRunner } from "../hooks/persistentProcessRunner";
import { ProcessingAdapterError } from "../hooks/processingAdapter";

const tempDirs: string[] = [];

function makeTempHome(): string {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "nexus-gw-logs-"));
  tempDirs.push(dir);
  return dir;
}

afterEach(() => {
  closeNexusLogsDbForTest();
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop()!;
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

describe("nexusLogsDb", () => {
  it("scrubs secrets, truncates stderr tail to 4 KiB, and filters by agent/event-glob/level/trace", () => {
    const home = makeTempHome();
    const dbPath = path.join(home, "logs", "logs.db");

    expect(scrubSecrets("Authorization: Bearer secretToken12345678")).not.toContain("secretToken12345678");
    expect(scrubSecrets("NEXUS_CLIENT_KEY=abc123def456")).not.toContain("abc123def456");
    expect(eventMatchesGlob("recording.child.exit", "recording.*")).toBe(true);
    expect(eventMatchesGlob("delivery.proxy.error", "recording.*")).toBe(false);
    expect(parseTimeSpec("10m", 1_000_000)).toBe(400_000);

    const longStderr = `${"x".repeat(6000)} Bearer tok_supersecret999 tail-marker`;
    const tail = truncateStderrTail(longStderr)!;
    expect(Buffer.byteLength(tail, "utf8")).toBeLessThanOrEqual(4096);
    expect(tail).toContain("tail-marker");
    expect(tail).not.toContain("tok_supersecret999");

    withTraceContext("tr_test_abc", () => {
      expect(currentTraceId()).toBe("tr_test_abc");
      emitGatewayLog(
        {
          level: "error",
          event: "recording.child.exit",
          summary: "child crashed with Bearer topsecret999999",
          outcome: "fail",
          agent: "vega",
          error: {
            kind: "child_exit",
            code: "recording_hook_child_exit",
            message: "exited 1",
            exit_code: 1,
            stderr_tail: "Traceback: NEXUS_MCP_TOKEN=secret_mcp_123",
          },
        },
        { dbPath, nexusHome: home },
      );
    });

    emitGatewayLog(
      {
        level: "info",
        event: "daemon.boot.ready",
        summary: "daemon ready",
        outcome: "ok",
        agent: "trisha",
      },
      { dbPath, nexusHome: home },
    );

    const hits = queryNexusLogs(
      {
        agent: "vega",
        events: ["recording.*"],
        minLevel: "warn",
        traceId: "tr_test_abc",
      },
      { dbPath, nexusHome: home },
    );
    expect(hits).toHaveLength(1);
    expect(hits[0]!.summary).not.toContain("topsecret999999");
    expect(hits[0]!.error?.stderr_tail).not.toContain("secret_mcp_123");
    expect(hits[0]!.trace_id).toBe("tr_test_abc");

    const httpResp = handleLogsHttpQuery(
      new Request("http://127.0.0.1/api/v1/logs?agent=vega&event=recording.*&trace=tr_test_abc"),
      { dbPath, nexusHome: home },
    );
    expect(httpResp.status).toBe(200);
    const catalogResp = handleLogsCatalogHttp();
    expect(catalogResp.status).toBe(200);
  });

  it("drains spool-*.jsonl files into logs.db and extracts/mints trace IDs", () => {
    const home = makeTempHome();
    const logsDir = path.join(home, "logs");
    const dbPath = path.join(logsDir, "logs.db");
    fs.mkdirSync(logsDir, { recursive: true });
    fs.writeFileSync(
      path.join(logsDir, "spool-proxy.jsonl"),
      `${JSON.stringify({
        v: 1,
        ts_ms: Date.now(),
        ts: new Date().toISOString(),
        level: "warn",
        component: "proxy",
        event: "delivery.proxy.ipc_error",
        summary: "daemon socket refused",
        outcome: "fail",
        trace_id: "tr_proxy_1",
        node: "test-node",
      })}\n`,
    );

    const drained = drainSpoolsIntoLogsDb(home, dbPath);
    expect(drained).toBe(1);
    const rows = queryNexusLogs({ traceId: "tr_proxy_1" }, { dbPath, nexusHome: home });
    expect(rows).toHaveLength(1);
    expect(rows[0]!.event).toBe("delivery.proxy.ipc_error");

    expect(extractOrMintTraceId({ "x-nexus-trace-id": "tr_custom_99" })).toBe("tr_custom_99");
    expect(extractOrMintTraceId({})).toMatch(/^tr_[0-9a-f]{18}$/);
  });

  it("PersistentProcessRunner records exit code and scrubbed stderr tail in logs.db without leaking stderr in ProcessingAdapterError", async () => {
    const home = makeTempHome();
    const prevHome = process.env.NEXUS_HOME;
    process.env.NEXUS_HOME = home;
    try {
      const runner = new PersistentProcessRunner({
        command: [
          process.execPath,
          "-e",
          'process.stderr.write("boom Bearer hidden_secret_token_999\\n"); process.exit(7);',
        ],
        generation: "gen-test-1",
      });
      await runner.closed;
      expect(runner.lastExitInfo.exitCode).toBe(7);
      expect(runner.lastExitInfo.stderrTail).toContain("boom");
      expect(runner.lastExitInfo.stderrTail).not.toContain("hidden_secret_token_999");

      const rows = queryNexusLogs(
        { events: ["recording.child.exit"] },
        { nexusHome: home },
      );
      expect(rows.length).toBeGreaterThanOrEqual(1);
      const last = rows[rows.length - 1]!;
      expect(last.error?.exit_code).toBe(7);
      expect(last.error?.stderr_tail).toContain("boom");
      expect(last.error?.stderr_tail).not.toContain("hidden_secret_token_999");

      // Invoking after exit still returns secret-free ProcessingAdapterError
      await expect(runner.invoke({})).rejects.toBeInstanceOf(ProcessingAdapterError);
    } finally {
      if (prevHome === undefined) delete process.env.NEXUS_HOME;
      else process.env.NEXUS_HOME = prevHome;
    }
  });
});

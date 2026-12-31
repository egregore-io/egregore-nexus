import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { createClient } from "@libsql/client";
import { afterEach, describe, expect, it } from "vitest";

import {
  closeNexusLogsDbForTest,
  currentTraceId,
  drainSpoolsIntoLogsDb,
  emitGatewayLog,
  emitGatewayLogBatch,
  eventMatchesGlob,
  extractOrMintTraceId,
  handleLogsCatalogHttp,
  handleLogsHttpIngest,
  handleLogsHttpQuery,
  MAX_INGEST_BATCH,
  MAX_INGEST_BYTES,
  parseTimeSpec,
  queryNexusLogs,
  scrubSecrets,
  seedRuntimeLogModeFromDisk,
  setRuntimeLogMode,
  truncateStderrTail,
  withTraceContext,
} from "./nexusLogsDb";
import { gatewayPushEvents } from "../agui/pushEventsBus.mjs";
import { makeDispatch } from "../../routes/api/v1/$";
import { migrateGatewayStore } from "../store/migrations";
import { bindProvenSocketCaller, runWithSocketLocality } from "../auth/requestIdentity";
import { issueBearerToken, issueOperatorBearerToken } from "../identity/bearer";
import { Kind, Locality, Tier } from "@shared/types";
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
          agent: "vector",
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
        agent: "triage",
      },
      { dbPath, nexusHome: home },
    );

    const hits = queryNexusLogs(
      {
        agent: "vector",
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
      new Request("http://127.0.0.1/api/v1/logs?agent=vector&event=recording.*&trace=tr_test_abc"),
      { dbPath, nexusHome: home },
    );
    expect(httpResp.status).toBe(200);
    const catalogResp = handleLogsCatalogHttp();
    expect(catalogResp.status).toBe(200);
  });

  it("reads spool-*.jsonl non-destructively without competing with Rust daemon drain and extracts/mints trace IDs", () => {
    const home = makeTempHome();
    const logsDir = path.join(home, "logs");
    const dbPath = path.join(logsDir, "logs.db");
    fs.mkdirSync(logsDir, { recursive: true });
    const spoolPath = path.join(logsDir, "spool-proxy.jsonl");
    fs.writeFileSync(
      spoolPath,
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

    // Gateway must never rename/unlink spool-*.jsonl (Rust daemon is the sole drainer into logs.db).
    expect(drainSpoolsIntoLogsDb(home, dbPath)).toBe(0);
    expect(fs.existsSync(spoolPath)).toBe(true);
    const rows = queryNexusLogs({ traceId: "tr_proxy_1" }, { dbPath, nexusHome: home });
    expect(rows).toHaveLength(1);
    expect(rows[0]!.event).toBe("delivery.proxy.ipc_error");
    expect(fs.existsSync(spoolPath)).toBe(true);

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

  it("ingests batched structured logs via POST /api/v1/logs with trace_id, client_message_id, duration_ms, and redaction", async () => {
    const home = makeTempHome();
    const dbPath = path.join(home, "logs", "logs.db");
    const req = new Request("http://127.0.0.1/api/v1/logs", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        records: [
          {
            level: "info",
            component: "lens.ui",
            event: "lens.delivery.transition",
            summary: "message sent with Bearer supersecret_abc123",
            outcome: "ok",
            trace_id: "tr_lens_1234567890",
            agent: "rover",
            session_id: "s_test_1",
            client_message_id: "cmsg_1",
            duration_ms: 42,
            data: { state: "in_context", api_key: "sk-hidden123456789" },
          },
          {
            level: "warn",
            component: "lens.bridge",
            event: "lens.bridge.invoke",
            summary: "command completed",
            outcome: "ok",
            trace_id: "tr_lens_1234567890",
            duration_ms: 128,
          },
        ],
      }),
    });
    const resp = await handleLogsHttpIngest(req, { dbPath, nexusHome: home });
    expect(resp.status).toBe(200);
    const body = (await resp.json()) as { ok: boolean; accepted: number };
    expect(body).toEqual({ ok: true, accepted: 2 });

    const rows = queryNexusLogs(
      { traceId: "tr_lens_1234567890", ascending: true },
      { dbPath, nexusHome: home },
    );
    expect(rows).toHaveLength(2);
    expect(rows[0]!.component).toBe("lens.ui");
    expect(rows[0]!.client_message_id).toBe("cmsg_1");
    expect(rows[0]!.duration_ms).toBe(42);
    expect(rows[0]!.summary).not.toContain("supersecret_abc123");
    expect(rows[0]!.data?.api_key).toBe("[REDACTED]");
    expect(rows[1]!.component).toBe("lens.bridge");
    expect(rows[1]!.duration_ms).toBe(128);
  });

  it("enforces POST /api/v1/logs batch cap (>500), 1 MiB body cap, component namespace, and 50ms busy spool fallback", async () => {
    const home = makeTempHome();
    const dbPath = path.join(home, "logs", "logs.db");

    // 1. >500 records rejected with 400.
    const tooMany = Array.from({ length: MAX_INGEST_BATCH + 1 }, (_, i) => ({
      level: "info",
      component: "lens.ui",
      event: `lens.test.${i}`,
      summary: "ok",
    }));
    const batchResp = await handleLogsHttpIngest(
      new Request("http://127.0.0.1/api/v1/logs", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ records: tooMany }),
      }),
      { dbPath, nexusHome: home },
    );
    expect(batchResp.status).toBe(400);

    // 2. >1 MiB body rejected with 413 (both content-length and streamed).
    const oversizePayload = JSON.stringify({
      records: [{ level: "info", component: "lens.ui", event: "lens.big", summary: "x".repeat(MAX_INGEST_BYTES + 128) }],
    });
    const headerOversizeResp = await handleLogsHttpIngest(
      new Request("http://127.0.0.1/api/v1/logs", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "content-length": String(Buffer.byteLength(oversizePayload)),
        },
        body: oversizePayload,
      }),
      { dbPath, nexusHome: home },
    );
    expect(headerOversizeResp.status).toBe(413);

    const streamOversizeResp = await handleLogsHttpIngest(
      new Request("http://127.0.0.1/api/v1/logs", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: oversizePayload,
      }),
      { dbPath, nexusHome: home },
    );
    expect(streamOversizeResp.status).toBe(413);

    // 3. Component is forced to lens.* or ingest.* (never spoofable as daemon/gateway/proxy).
    const compResp = await handleLogsHttpIngest(
      new Request("http://127.0.0.1/api/v1/logs", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          records: [
            { level: "info", component: "daemon", event: "spoof.1", summary: "a", trace_id: "tr_comp_check" },
            { level: "info", component: "gateway", event: "spoof.2", summary: "b", trace_id: "tr_comp_check" },
            { level: "info", component: "lens", event: "lens.bare", summary: "c", trace_id: "tr_comp_check" },
            { level: "info", component: "lens.ui", event: "lens.ok", summary: "d", trace_id: "tr_comp_check" },
            { level: "info", component: "ingest.ext", event: "ingest.ok", summary: "e", trace_id: "tr_comp_check" },
            { level: "info", event: "missing.comp", summary: "f", trace_id: "tr_comp_check" },
          ],
        }),
      }),
      { dbPath, nexusHome: home },
    );
    expect(compResp.status).toBe(200);
    const compRows = queryNexusLogs({ traceId: "tr_comp_check", ascending: true }, { dbPath, nexusHome: home });
    expect(compRows.map((r) => r.component)).toEqual([
      "ingest.daemon",
      "ingest.gateway",
      "lens.app",
      "lens.ui",
      "ingest.ext",
      "ingest.unknown",
    ]);

    // 4. Gateway never opens SQLite logs.db directly; emitGatewayLogBatch appends straight to
    //    spool-gateway.jsonl without blocking and drains cleanly into the local JSONL journal.
    const t0 = Date.now();
    emitGatewayLogBatch(
      [{ level: "warn", component: "lens.ui", event: "lens.locked.test", summary: "spooled", trace_id: "tr_locked_spool" }],
      { dbPath, nexusHome: home },
    );
    const elapsed = Date.now() - t0;
    expect(elapsed).toBeLessThan(1000);

    const spoolPath = path.join(home, "logs", "spool-gateway.jsonl");
    expect(fs.existsSync(spoolPath)).toBe(true);
    expect(fs.readFileSync(spoolPath, "utf8")).toContain("lens.locked.test");
    const drained = drainSpoolsIntoLogsDb(home, dbPath);
    expect(drained).toBe(0);
    expect(fs.existsSync(spoolPath)).toBe(true);
    const drainedRows = queryNexusLogs({ traceId: "tr_locked_spool" }, { dbPath, nexusHome: home, drainSpools: false });
    expect(drainedRows).toHaveLength(1);
    expect(fs.existsSync(spoolPath)).toBe(true);
  });

  it("route POST /api/v1/logs enforces 401 unauthenticated, 403 owner-passkey/agent/non-local/forwarded, and 200 direct local operator", async () => {
    const home = makeTempHome();
    const dbFile = path.join(home, "gateway.db");
    const db = createClient({ url: `file:${dbFile}` });
    await migrateGatewayStore(db);
    try {
      const validBody = JSON.stringify({
        records: [{ level: "info", component: "lens.ui", event: "lens.route.test", summary: "hi", trace_id: "tr_route_ok" }],
      });

      const remoteDispatch = makeDispatch({
        db: async () => db,
        canonicalDb: () => db,
        authMode: "remote-human",
        requireLocalSocket: true,
        commandIngress: { nexusHome: home } as any,
        now: () => 2_000,
      });

      // 1. Unauthenticated -> 401.
      const unauthResp = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: false },
        () =>
          remoteDispatch(
            new Request("http://127.0.0.1/api/v1/logs", {
              method: "POST",
              headers: { "content-type": "application/json" },
              body: validBody,
            }),
          ),
      );
      expect(unauthResp.status).toBe(401);

      // 2. Agent admin bearer token and external human admin bearer token -> 403.
      const agentBearer = await issueBearerToken(
        {
          actor: {
            name: "agent-caller",
            agentId: "a_agent",
            project: "default",
            kind: Kind.Agent,
            tier: Tier.Admin,
            locality: Locality.Local,
            scopes: ["admin:*"],
          },
          scopes: ["admin:*"],
        },
        { db, now: () => 1_000 },
      );
      const externalHumanBearer = await issueBearerToken(
        {
          actor: {
            name: "remote-human-admin",
            project: "default",
            kind: Kind.Human,
            tier: Tier.Admin,
            locality: Locality.External,
            scopes: ["admin:*"],
          },
          scopes: ["admin:*"],
        },
        { db, now: () => 1_000 },
      );
      for (const token of [agentBearer.accessToken, externalHumanBearer.accessToken]) {
        const resp = await runWithSocketLocality(
          { remoteAddress: "127.0.0.1", forwarded: false },
          () =>
            remoteDispatch(
              new Request("http://127.0.0.1/api/v1/logs", {
                method: "POST",
                headers: {
                  "content-type": "application/json",
                  authorization: `Bearer ${token}`,
                },
                body: validBody,
              }),
            ),
        );
        expect(resp.status).toBe(403);
      }

      // 3. Owner passkey caller (reachable remotely over relay) -> 403 even on loopback.
      const ownerPasskeyReq = bindProvenSocketCaller(
        new Request("http://127.0.0.1/api/v1/logs", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: validBody,
        }),
        {
          name: "owner",
          project: "default",
          kind: Kind.Human,
          tier: Tier.Admin,
          locality: Locality.Local,
          access: "owner",
          ownerSession: {
            sessionId: "ds_owner_logs",
            deviceId: "dev_owner_logs",
            keyEpoch: 1,
            policyRevision: 1,
            expiresAt: 9_999_999_999,
            idleTimeoutMs: 60_000,
          },
          scopes: ["admin:*"],
        },
      );
      const ownerPasskeyResp = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: false },
        () => remoteDispatch(ownerPasskeyReq),
      );
      expect(ownerPasskeyResp.status).toBe(403);

      // 4. Local operator bearer with forwarded header, non-loopback URL, or non-loopback socket -> 403.
      const localOpBearer = await issueOperatorBearerToken(
        { name: "owner-local", scopes: ["admin:*"] },
        { db, now: () => 1_000 },
      );

      const forwardedResp = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: false },
        () =>
          remoteDispatch(
            new Request("http://127.0.0.1/api/v1/logs", {
              method: "POST",
              headers: {
                "content-type": "application/json",
                authorization: `Bearer ${localOpBearer.accessToken}`,
                "x-forwarded-for": "203.0.113.5",
              },
              body: validBody,
            }),
          ),
      );
      expect(forwardedResp.status).toBe(403);

      const nonLoopbackUrlResp = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: false },
        () =>
          remoteDispatch(
            new Request("https://gateway.example.com/api/v1/logs", {
              method: "POST",
              headers: {
                "content-type": "application/json",
                authorization: `Bearer ${localOpBearer.accessToken}`,
              },
              body: validBody,
            }),
          ),
      );
      expect(nonLoopbackUrlResp.status).toBe(403);

      const nonLoopbackSocketResp = await runWithSocketLocality(
        { remoteAddress: "198.51.100.42", forwarded: false },
        () =>
          remoteDispatch(
            new Request("http://127.0.0.1/api/v1/logs", {
              method: "POST",
              headers: {
                "content-type": "application/json",
                authorization: `Bearer ${localOpBearer.accessToken}`,
              },
              body: validBody,
            }),
          ),
      );
      expect(nonLoopbackSocketResp.status).toBe(403);

      // 5. Direct loopback local operator (with daemon-verified x-nexus-operator-token) -> 200 and persisted into logs.db.
      const localDispatch = makeDispatch({
        db: async () => db,
        canonicalDb: () => db,
        authMode: "local-operator",
        requireLocalSocket: true,
        verifyLocalOperatorToken: async (token) => token === "nx_op_logs_test",
        commandIngress: { nexusHome: home } as any,
        now: () => 2_000,
      });
      const localOkResp = await runWithSocketLocality(
        { remoteAddress: "127.0.0.1", forwarded: false },
        () =>
          localDispatch(
            new Request("http://127.0.0.1/api/v1/logs", {
              method: "POST",
              headers: {
                "content-type": "application/json",
                "x-nexus-operator-token": "nx_op_logs_test",
              },
              body: validBody,
            }),
          ),
      );
      expect(localOkResp.status).toBe(200);
      const okJson = (await localOkResp.json()) as { ok: boolean; accepted: number };
      expect(okJson).toEqual({ ok: true, accepted: 1 });
      const persisted = queryNexusLogs({ traceId: "tr_route_ok" }, { nexusHome: home });
      expect(persisted).toHaveLength(1);
      expect(persisted[0]!.component).toBe("lens.ui");
    } finally {
      db.close();
    }
  });

  it("suppresses non-error logs in errors mode and switches live via push event", () => {
    const home = fs.mkdtempSync(path.join(os.tmpdir(), "nexus-logmode-gw-"));
    try {
      setRuntimeLogMode("errors");
      const infoSuppressed = emitGatewayLog(
        { level: "info", event: "gateway.http.request", summary: "suppressed info" },
        { nexusHome: home },
      );
      const warnSuppressed = emitGatewayLog(
        { level: "warn", event: "daemon.timer.slow", summary: "suppressed warn" },
        { nexusHome: home },
      );
      const errKept = emitGatewayLog(
        { level: "error", event: "gateway.http.error", summary: "kept error" },
        { nexusHome: home },
      );
      expect(infoSuppressed).toBeNull();
      expect(warnSuppressed).toBeNull();
      expect(errKept?.level).toBe("error");

      gatewayPushEvents.notifyLogSettingsChanged({
        mode: "everything",
        source: "saved",
        channel: "release",
      });
      const infoAllowed = emitGatewayLog(
        { level: "info", event: "gateway.http.request", summary: "allowed info" },
        { nexusHome: home },
      );
      expect(infoAllowed?.level).toBe("info");
    } finally {
      setRuntimeLogMode("unset");
      fs.rmSync(home, { recursive: true, force: true });
    }
  });

  it("seeds runtime log mode from saved log-mode or released channel stamp on startup and resyncs on reconnect frame", () => {
    const home = fs.mkdtempSync(path.join(os.tmpdir(), "nexus-logmode-seed-"));
    try {
      const channelFile = path.join(home, "RELEASE-CHANNEL");
      // Explicit released stamp defaults to errors when no saved override exists.
      fs.writeFileSync(channelFile, "released\n");
      expect(seedRuntimeLogModeFromDisk(home, channelFile)).toBe("errors");
      expect(
        emitGatewayLog({ level: "info", event: "gateway.http.request", summary: "suppressed" }, { nexusHome: home }),
      ).toBeNull();

      // Saved override takes precedence over channel stamp.
      fs.writeFileSync(path.join(home, "log-mode"), "everything\n");
      expect(seedRuntimeLogModeFromDisk(home, channelFile)).toBe("everything");

      // Reconnect push frame resyncs missed change to errors immediately.
      gatewayPushEvents.notifyLogSettingsChanged({
        mode: "errors",
        source: "saved",
        channel: "released",
      });
      expect(
        emitGatewayLog({ level: "info", event: "gateway.http.request", summary: "suppressed after resync" }, { nexusHome: home }),
      ).toBeNull();
    } finally {
      setRuntimeLogMode("unset");
      fs.rmSync(home, { recursive: true, force: true });
    }
  });
});

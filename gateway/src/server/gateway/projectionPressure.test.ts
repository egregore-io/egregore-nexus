// @vitest-environment node
import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { AddressInfo } from "node:net";
import { expect, it } from "vitest";
import { createHeadlessGatewayServer } from "./headless";
import { closeGatewayStore, getGatewayStore } from "../store/client";
import { applyCanonicalProjection } from "../projection/apply";

it.skipIf(process.platform === "win32")("serves HTTP liveness while a projection waits for a real SQLite writer", async () => {
  const dir = await mkdtemp(join(tmpdir(), "projection-pressure-"));
  const file = join(dir, "gateway.db");
  const db = await getGatewayStore({ NEXUS_GATEWAY_DB: "file:" + file });
  const server = await createHeadlessGatewayServer(undefined, {
    startHooks: async () => undefined, startProjection: async () => {}, stopProjection: async () => {}, stopHooks: async () => {},
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const url = `http://127.0.0.1:${(server.address() as AddressInfo).port}/api/v1/health/live`;
  const locker = spawn("python3", ["-I", "-c", [
    "import sqlite3, sys, time", "c=sqlite3.connect(sys.argv[1])", "c.execute('BEGIN IMMEDIATE')",
    "print('locked', flush=True)", "time.sleep(1.2)", "c.rollback()",
  ].join("\n"), file], { stdio: ["ignore", "pipe", "inherit"] });
  const closed = once(locker, "close");
  try {
    await once(locker.stdout, "data");
    const start = performance.now();
    const writing = applyCanonicalProjection(db, { version: 1, kind: "identity.upserted",
      seq: 1, daemonEpoch: "boot", eventId: "one", occurredAt: 1, payload: { agentId: "a_one" } });
    const response = await fetch(url, { headers: { cookie: "nexus_human=synthetic" } });
    const elapsed = performance.now() - start;
    const [readiness, cookieReadiness] = await Promise.all([
      fetch(url.slice(0, -5)),
      fetch(url.slice(0, -5), { headers: { cookie: "nexus_human=synthetic" } }),
    ]);
    const probeElapsed = performance.now() - start;
    await writing;
    console.info("isolated SQLite writer held 1200 ms; liveness", Math.round(elapsed), "ms; readiness", Math.round(probeElapsed), "ms");
    expect([readiness.status, cookieReadiness.status]).toEqual([503, 503]);
    expect(probeElapsed).toBeLessThan(850);
    expect((await fetch(url.slice(0, -5))).status).toBe(200);
    expect(elapsed).toBeLessThan(600);
    expect(response.status).toBe(200);
  } finally {
    locker.kill(); await closed;
    await server.shutdown(); await closeGatewayStore();
    await rm(dir, { recursive: true, force: true });
  }
});

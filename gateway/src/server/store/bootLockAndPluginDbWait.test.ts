// @vitest-environment node
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createClient } from "@libsql/client";
import { afterEach, describe, expect, it } from "vitest";

import { shouldUseDaemonPluginDb } from "./client";
import {
  acquireLegacyConsumerOwnership,
  resolveLegacyOwnerLockPath,
} from "./legacyConsumerFence";
import { waitForDaemonIpcBootEvent } from "./pluginDbClient";

const tempDirs: string[] = [];
afterEach(async () => {
  await Promise.all(
    tempDirs.splice(0).map((dir) => rm(dir, { recursive: true, force: true })),
  );
});

describe("Gateway boot fallback, owner lock path, and event-driven plugin.db wait", () => {
  it("defaults file-backed ownerLockPath to gateway-processing-owner.lock (never stream.db)", async () => {
    const dir = await mkdtemp(join(tmpdir(), "gw-owner-lock-"));
    tempDirs.push(dir);
    const dbPath = join(dir, "gateway.db");
    const streamPath = join(dir, "stream.db");
    await writeFile(streamPath, "");

    const db = createClient({ url: `file:${dbPath}` });
    try {
      await db.execute("CREATE TABLE IF NOT EXISTS probe (id INTEGER PRIMARY KEY)");
      const resolved = await resolveLegacyOwnerLockPath({
        db,
        env: { NEXUS_HOME: dir, NEXUS_STREAM_DB_PATH: streamPath },
      });
      expect(resolved.lockPath).toBe(join(dir, "gateway-processing-owner.lock"));
      expect(resolved.lockPath).not.toBe(streamPath);

      const lease = await acquireLegacyConsumerOwnership({
        db,
        env: { NEXUS_HOME: dir, NEXUS_STREAM_DB_PATH: streamPath },
      });
      try {
        expect(lease.ownerLockPath).toBe(join(dir, "gateway-processing-owner.lock"));
        lease.assertStillAllowed();
      } finally {
        lease.release();
      }
    } finally {
      db.close();
    }
  });

  it("never falls back to legacy gateway.db during transient daemon boot once plugins/registry.json exists", async () => {
    const dir = await mkdtemp(join(tmpdir(), "gw-plugin-db-home-"));
    tempDirs.push(dir);

    expect(shouldUseDaemonPluginDb({ NEXUS_HOME: dir })).toBe(false);

    // Cutover home with plugins/registry.json present while daemon-ipc-endpoint.json and
    // daemon.lock are transiently absent during daemon restart -> MUST stay true (wait for plugin.db IPC).
    await mkdir(join(dir, "plugins"), { recursive: true });
    await writeFile(join(dir, "plugins", "registry.json"), JSON.stringify({ plugins: {} }));
    expect(shouldUseDaemonPluginDb({ NEXUS_HOME: dir })).toBe(true);

    // Stale default NEXUS_GATEWAY_DB=file:<nexusHome>/gateway.db on a cutover home -> still true.
    expect(
      shouldUseDaemonPluginDb({
        NEXUS_HOME: dir,
        NEXUS_GATEWAY_DB: `file:${join(dir, "gateway.db")}`,
      }),
    ).toBe(true);

    // Explicit non-default NEXUS_GATEWAY_DB override is still honored.
    expect(
      shouldUseDaemonPluginDb({
        NEXUS_HOME: dir,
        NEXUS_GATEWAY_DB: `file:${join(dir, "custom-override.db")}`,
      }),
    ).toBe(false);
  });

  it("wakes event-driven on daemon-ipc-endpoint.json creation without waiting for fallback timer", async () => {
    const dir = await mkdtemp(join(tmpdir(), "gw-ipc-watch-"));
    tempDirs.push(dir);
    await mkdir(dir, { recursive: true });

    const startedAt = Date.now();
    const waitPromise = waitForDaemonIpcBootEvent(dir, 10_000);

    setTimeout(() => {
      void writeFile(join(dir, "daemon-ipc-endpoint.json"), JSON.stringify({ version: 1 }));
    }, 40);

    await waitPromise;
    const elapsedMs = Date.now() - startedAt;
    expect(elapsedMs).toBeLessThan(2_000);
  });
});

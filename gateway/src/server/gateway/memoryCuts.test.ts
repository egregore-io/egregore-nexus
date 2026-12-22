// @vitest-environment node
import { execFile } from "node:child_process";
import { mkdtemp, readFile, rm, stat } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { promisify } from "node:util";
import { describe, expect, test } from "vitest";
// @ts-expect-error ESM build script has no .d.ts declaration
import { buildGatewayPackage, gatewayPackageBuildOptions } from "../../../scripts/build-gateway-package.mjs";

const execFileAsync = promisify(execFile);
const gatewayRoot = resolve(dirname(fileURLToPath(import.meta.url)), "../../..");

describe("Gateway RAM cuts contract (.73)", () => {
  test("esbuild headless package enables minify with keepNames, cuts bundle size, and never loads native @libsql on import", async () => {
    const opts = gatewayPackageBuildOptions(gatewayRoot);
    expect(opts.minify).toBe(true);
    expect(opts.keepNames).toBe(true);

    const outDir = await mkdtemp(join(tmpdir(), "gw-ram-minify-"));
    try {
      await buildGatewayPackage(gatewayRoot, outDir);
      const headlessPath = join(outDir, "headless.mjs");
      const headlessStat = await stat(headlessPath);
      // Unminified headless.mjs was ~9.26 MB; minified with keepNames should be well under 6 MB.
      expect(headlessStat.size).toBeLessThan(6 * 1024 * 1024);

      // Importing headless.mjs in a clean Node process must NOT load the native @libsql addon.
      const entryUrl = pathToFileURL(headlessPath).href;
      const { stdout } = await execFileAsync(
        process.execPath,
        [
          "--optimize-for-size",
          "--max-old-space-size=192",
          "--max-semi-space-size=4",
          "--input-type=module",
          "-e",
          `await import(${JSON.stringify(entryUrl)}); const r = process.report.getReport(); const libsql = (r.sharedObjects || []).filter(s => /libsql/i.test(s)); console.log(JSON.stringify({ libsql, rssMb: Math.round(process.memoryUsage.rss() / 1048576) }));`,
        ],
        { env: { ...process.env, MALLOC_ARENA_MAX: "2" } },
      );
      const parsed = JSON.parse(stdout.trim()) as { libsql: string[]; rssMb: number };
      expect(parsed.libsql).toEqual([]);
    } finally {
      await rm(outDir, { recursive: true, force: true });
    }
  }, 30_000);

  test("store/client.ts, agui/streamStoreRelay.ts, and drizzle/client.ts never eagerly import @libsql/client", async () => {
    for (const rel of [
      "src/server/store/client.ts",
      "src/server/agui/streamStoreRelay.ts",
    ]) {
      const src = await readFile(join(gatewayRoot, rel), "utf8");
      expect(src).not.toMatch(/^\s*import\s*\{[^}]*\bcreateClient\b[^}]*\}\s*from\s*["']@libsql\/client["']/m);
      expect(src).toContain('import("@libsql/client")');
    }
    const drizzleClient = await readFile(join(gatewayRoot, "src/drizzle/client.ts"), "utf8");
    expect(drizzleClient).not.toMatch(/from\s+["']drizzle-orm\/libsql\/node["']/);
    expect(drizzleClient).toMatch(/from\s+["']drizzle-orm\/libsql\/driver-core["']/);
  });

  test("recording/hotCacheSqlite.ts caps SQLite page caches to 4MB RW and 2MB RO", async () => {
    const src = await readFile(join(gatewayRoot, "src/server/recording/hotCacheSqlite.ts"), "utf8");
    expect(src).toContain("PRAGMA cache_size = -4096;");
    expect(src).toContain("PRAGMA cache_size = -2048;");
    expect(src).not.toContain("PRAGMA cache_size = -32768");
    expect(src).not.toContain("PRAGMA cache_size = -8192");
  });
});

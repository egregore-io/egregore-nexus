// Focused Gateway gate for a clean Node-only build worker or a prepared checkout.
import { spawnSync } from "node:child_process";
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { gatewayPackageBuildOptions, validateGatewayBundle } from "./build-gateway-package.mjs";

process.chdir(join(import.meta.dirname, ".."));
function run(command, ...args) {
  const result = spawnSync(command, args, { stdio: "inherit" });
  if (result.error) throw result.error;
  if (result.status !== 0) process.exitCode = result.status ?? 1;
}

if (!existsSync("node_modules/.bin/vitest")) {
  const pnpm = ["exec", "--yes", "--package=pnpm@11.29.0", "--", "pnpm"];
  run("npm", ...pnpm, "install", "--frozen-lockfile", "--ignore-scripts");
  if (process.exitCode) process.exit(process.exitCode);
  run("npm", ...pnpm, "rebuild", "esbuild");
  if (process.exitCode) process.exit(process.exitCode);
}

const home = mkdtempSync(join(tmpdir(), "lens-gateway-check-"));
try {
  Object.assign(process.env, {
    NEXUS_HOME: join(home, "nexus"), NEXUS_NO_AUTOSTART: "1",
    LENS_DATA_HOME: join(home, "lens"), XDG_CONFIG_HOME: join(home, "config"),
    XDG_CACHE_HOME: join(home, "cache"), XDG_DATA_HOME: join(home, "data"),
  });
  run(process.execPath, "node_modules/vitest/vitest.mjs", "run", "--maxWorkers=2",
    "src/server/remote/tunnel.test.ts", "src/server/remote/relayBlindTunnel.test.ts",
    "src/routes/lensLogin.test.ts", "-t", "T-1300");
  run(process.execPath, "node_modules/typescript/bin/tsc", "--noEmit");
  if (process.exitCode) throw Error("Lens relay tests or Gateway TypeScript checks failed");
  console.log("Gateway TypeScript passed");
  const { build } = await import("esbuild");
  const bundle = await build(gatewayPackageBuildOptions());
  validateGatewayBundle(bundle.metafile);
  if (!bundle.metafile.inputs["src/server/remote/lens.ts"]) throw Error("Missing Lens proxy in headless bundle");
  console.log("Lens proxy included in validated headless bundle");
} finally {
  rmSync(home, { recursive: true, force: true });
}

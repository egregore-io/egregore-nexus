#!/usr/bin/env node

import { createRequire } from "node:module";
import { delimiter, dirname, join } from "node:path";
import { homedir } from "node:os";
import { fileURLToPath } from "node:url";
import { setNpmLauncherContext } from "@egregore/nexus-cli/lib/install-context.mjs";

const launcherPath = fileURLToPath(import.meta.url);
const packageRoot = dirname(dirname(launcherPath));

// Keep the user's own harness choices first. Add the package-managed Claude shim
// only as a fallback, and let Claude handle its own sign-in when started.
const path = (process.env.PATH ?? "").split(delimiter).filter(Boolean);
if (!path.includes(dirname(process.execPath))) path.push(dirname(process.execPath));
if (process.platform !== "win32") {
  const userBin = join(homedir(), ".local", "bin");
  if (!path.includes(userBin)) path.push(userBin);
  process.env.NEXUS_GATEWAY_BIN ||= join(packageRoot, "bin", "nexus-gateway.mjs");
}
const require = createRequire(import.meta.url);
try {
  const claude = require.resolve("@anthropic-ai/claude-code/package.json");
  path.push(join(dirname(claude), "..", "..", ".bin"));
} catch (error) {
  if (error.code !== "MODULE_NOT_FOUND") throw error;
}
process.env.PATH = path.join(delimiter);
setNpmLauncherContext({
  packageName: "@egregore/nexus",
  packageRoot,
  launcherPath,
});
await import("@egregore/nexus-cli/bin/nexus.mjs");

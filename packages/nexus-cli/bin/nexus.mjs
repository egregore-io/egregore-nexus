#!/usr/bin/env node

import { dirname } from "node:path";
import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { resolveNativeBinary } from "../lib/native-package.mjs";
import { npmInstallContext } from "../lib/install-context.mjs";

const launcherPath = fileURLToPath(import.meta.url);
const packageRoot = dirname(dirname(launcherPath));
let executable;
try {
  executable = resolveNativeBinary({ packageRoot });
} catch (error) {
  process.stderr.write(`${error.message}\n`);
  process.exit(127);
}

const child = spawnSync(executable, process.argv.slice(2), {
  stdio: "inherit",
  env: npmInstallContext({
    defaultPackageName: "@egregore/nexus-cli",
    defaultPackageRoot: packageRoot,
    defaultLauncherPath: launcherPath,
    nativeBinary: executable,
    env: process.env,
  }),
  windowsHide: false,
});
if (child.error) throw child.error;
if (child.signal) {
  process.kill(process.pid, child.signal);
} else {
  process.exit(child.status ?? 1);
}

#!/usr/bin/env node

import { existsSync, readFileSync, readlinkSync, rmSync } from "node:fs";
import { homedir } from "node:os";
import { dirname, join, resolve } from "node:path";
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

function isLifecycleOrMetaCommand(argv) {
  const first = argv.find((arg) => !arg.startsWith("-")) ?? "";
  if (first === "daemon") return true;
  if (argv.includes("--version") || argv.includes("-V") || argv.includes("--help") || argv.includes("-h")) {
    return true;
  }
  return false;
}

function checkOutdatedRunningDaemon(argv) {
  if (isLifecycleOrMetaCommand(argv) || process.env.NEXUS_ALLOW_DAEMON_MISMATCH === "1") return;
  const nexusHome = process.env.NEXUS_HOME?.trim()
    ? resolve(process.env.NEXUS_HOME.trim())
    : join(process.env.HOME || process.env.USERPROFILE || homedir(), ".nexus");
  const pidPath = join(nexusHome, "daemon.pid");
  const markerPath = join(nexusHome, ".daemon-upgrade-pending.json");

  let runningPid = null;
  if (existsSync(pidPath)) {
    const parsed = Number.parseInt(readFileSync(pidPath, "utf8").trim(), 10);
    if (Number.isInteger(parsed) && parsed > 0) {
      try {
        process.kill(parsed, 0);
        runningPid = parsed;
      } catch (err) {
        if (err?.code === "EPERM") runningPid = parsed;
      }
    }
  }

  if (existsSync(markerPath)) {
    try {
      const marker = JSON.parse(readFileSync(markerPath, "utf8"));
      if (runningPid && marker?.pid === runningPid) {
        process.stderr.write(
          `error: an older Nexus daemon (pid ${runningPid}) is still running while a newer CLI is installed.\n` +
          `Run \`nexus daemon restart\` (or \`nexus daemon stop\` then \`nexus daemon start\`) to upgrade the running daemon first.\n`,
        );
        process.exit(1);
      }
      rmSync(markerPath, { force: true });
    } catch {
      rmSync(markerPath, { force: true });
    }
  }

  if (process.platform === "linux" && runningPid) {
    try {
      const exeTarget = readlinkSync(`/proc/${runningPid}/exe`);
      if (exeTarget.endsWith(" (deleted)")) {
        process.stderr.write(
          `error: an older Nexus daemon (pid ${runningPid}, unlinked binary) is still running while a newer CLI is installed.\n` +
          `Run \`nexus daemon restart\` (or \`nexus daemon stop\` then \`nexus daemon start\`) to upgrade the running daemon first.\n`,
        );
        process.exit(1);
      }
    } catch {
      // Ignore permission/race errors reading /proc.
    }
  }
}

checkOutdatedRunningDaemon(process.argv.slice(2));

const env = npmInstallContext({
  defaultPackageName: "@egregore/nexus-cli",
  defaultPackageRoot: packageRoot,
  defaultLauncherPath: launcherPath,
  nativeBinary: executable,
  env: process.env,
});

// Nexus lets a person start an agent only right from their shell. So Node makes way for it where it can.
const temporary = ["exec", "dlx"].includes(process.env.npm_command ?? "");
if (!temporary && process.platform !== "win32" && typeof process.execve === "function") {
  process.execve(executable, [executable, ...process.argv.slice(2)], env);
}

const child = spawnSync(executable, process.argv.slice(2), { stdio: "inherit", env, windowsHide: false });
if (child.status && process.stdin.isTTY && ["launch", "resume"].includes(process.argv[2])) {
  const remedy = temporary ? "Install it with `npm install --global @egregore/nexus` and start `nexus` itself."
    : process.platform === "win32" ? "Install it again without --ignore-scripts, and open a new terminal."
    : `Node ${process.versions.node} cannot make way for it. Use a current Node 22 or 24.`;
  process.stderr.write(`If Nexus took you for a script: Node stands between your terminal and Nexus. ${remedy}\n`);
}
if (child.error) throw child.error;
if (child.signal) {
  process.kill(process.pid, child.signal);
} else {
  process.exit(child.status ?? 1);
}

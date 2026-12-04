#!/usr/bin/env node

import { spawnSync } from "node:child_process";
import { userInfo } from "node:os";
import { existsSync, readFileSync, realpathSync, statSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { materializeNativeBinary } from "../lib/native-package.mjs";
import { pathGuidance } from "../lib/path-guidance.mjs";
import { persistNpmPath } from "../lib/path-setup.mjs";

// This must precede old updater verification, which has already captured this facade's
// canonical native pathname. Native failures are installation failures, never PATH-guidance noise.
const packageRoot = dirname(dirname(fileURLToPath(import.meta.url)));
try {
  // Workspace native templates have no release binaries yet. This narrowly recognized
  // source install must not fetch unpublished platform packages or compile a native CLI.
  if (!isSourceWorkspaceInstall(packageRoot, process.env)) materializeNativeBinary({ packageRoot });
} catch (error) {
  process.stderr.write(`${error.message}\n`);
  process.exit(1);
}

try {
  if (isGlobalInstall(process.env)) {
    const prefix = globalPrefix(process.env);
    const context = {
      platform: process.platform,
      shell: process.env.SHELL || userInfo().shell,
      pathValue: process.env.PATH,
      prefix,
      home: process.env.HOME ?? process.env.USERPROFILE,
    };
    let profileConfigured = false;
    try {
      profileConfigured = persistNpmPath({
        ...context, uid: process.getuid?.(), nodeBin: dirname(process.execPath),
      });
    } catch {
      // Keep the manual guidance when a profile is unavailable or cannot be changed.
    }
    const guidance = pathGuidance({ ...context, profileConfigured });
    if (guidance) process.stdout.write(`${guidance}\n`);
  }
} catch {
  // PATH guidance must never turn a successful package extraction into a failed installation.
}

function isGlobalInstall(env) {
  return env.npm_config_global === "true" || env.npm_config_location === "global";
}

function globalPrefix(env) {
  if (env.npm_config_prefix) return env.npm_config_prefix;
  if (!env.npm_execpath) return undefined;

  const result = spawnSync(process.execPath, [env.npm_execpath, "prefix", "--global"], {
    encoding: "utf8",
    env,
    windowsHide: true,
  });
  return result.status === 0 ? result.stdout.trim() : undefined;
}

function isSourceWorkspaceInstall(packageRoot, env) {
  if (!/^pnpm\//.test(env.npm_config_user_agent ?? "") || env.npm_lifecycle_event !== "postinstall") return false;
  try {
    const canonical = realpathSync(packageRoot);
    const checkout = resolve(canonical, "../..");
    if (canonical !== join(checkout, "packages", "nexus-cli")) return false;
    const cwd = realpathSync(env.INIT_CWD ?? "");
    if (cwd !== checkout && cwd !== join(checkout, "gateway")) return false;
    const manifest = JSON.parse(readFileSync(join(canonical, "package.json"), "utf8"));
    return manifest.name === "@egregore/nexus-cli"
      && readFileSync(join(checkout, "VERSION"), "utf8").trim() === manifest.version
      && statSync(join(checkout, "core", "Cargo.toml")).isFile()
      && statSync(join(checkout, "gateway", "pnpm-workspace.yaml")).isFile()
      && existsSync(join(checkout, ".git"));
  } catch { return false; }
}

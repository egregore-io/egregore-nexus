#!/usr/bin/env node

import { spawnSync } from "node:child_process";
import { userInfo } from "node:os";
import { dirname } from "node:path";
import { pathGuidance } from "../lib/path-guidance.mjs";
import { persistNpmPath } from "../lib/path-setup.mjs";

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

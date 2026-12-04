import { randomUUID } from "node:crypto";
import { readFileSync, renameSync, rmSync, writeFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

// The old updater renders the Gateway launcher directly into the service.
// This header lets that service find Node even under a minimal manager PATH;
// Node also accepts the same script when the new service invokes it explicitly.
if (process.platform !== "win32" && (
  process.env.npm_config_global === "true" || process.env.npm_config_location === "global"
)) {
  const launcher = fileURLToPath(new URL("../bin/nexus-gateway.mjs", import.meta.url));
  const source = readFileSync(launcher, "utf8");
  const stock = "#!/usr/bin/env node\n";
  const pinned = "#!/bin/sh\n':' //; exec ";
  const pinnedEnd = source.indexOf("\n", pinned.length);
  const body = source.startsWith(stock)
    ? source.slice(stock.length)
    : source.startsWith(pinned) && pinnedEnd !== -1
      ? source.slice(pinnedEnd + 1)
      : undefined;
  if (body === undefined || /[\r\n]/.test(process.execPath)) {
    throw new Error("Cannot pin Node for the installed Nexus Gateway launcher");
  }

  const node = "'" + process.execPath.replaceAll("'", "'\\''") + "'";
  const temporary = `${launcher}.${randomUUID()}.tmp`;
  try {
    writeFileSync(temporary, `${pinned}${node} "$0" "$@"\n${body}`, { flag: "wx", mode: 0o755 });
    renameSync(temporary, launcher);
  } finally {
    rmSync(temporary, { force: true });
  }
}

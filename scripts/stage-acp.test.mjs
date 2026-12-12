import test from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync, readFileSync, readdirSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { spawn, spawnSync } from "node:child_process";
import { once } from "node:events";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";

const stage = fileURLToPath(new URL("./stage-acp.mjs", import.meta.url));
test("staged ACP adapters use the selected CLI, preserve home and verify offline", async (t) => {
  const root = mkdtempSync(join(tmpdir(), "nexus acp "));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const dest = join(root, "acp");
  const run = (...args) =>
    spawnSync(process.execPath, [stage, "--dest", dest, ...args], { encoding: "utf8", timeout: 120000 });
  const check = (result) => assert.equal(result.status, 0, result.stderr);
  check(run());
  check(run("--verify"));
  const manifest = JSON.parse(readFileSync(join(dest, "manifest.json")));
  assert.deepEqual(Object.keys(manifest).sort(), ["agy", "claude", "codex", "hermes", "opencode"]);
  assert.deepEqual(readdirSync(join(dest, "bin")).sort(), ["claude-agent-acp.mjs", "codex-acp.mjs"]);
  assert(!readdirSync(dest, { recursive: true }).some((p) => p.includes("node_modules")));
  if (process.platform !== "win32") {
    for (const [harness, key, mode] of [
      ["codex", "CODEX_PATH", "cli"],
      ["claude", "CLAUDE_CODE_EXECUTABLE", "--cli"],
    ]) {
      const { bridge, version } = manifest[harness];
      const adapter = join(dest, "bin", bridge + ".mjs");
      const env = { HOME: root, PATH: root, CODEX_HOME: root, CLAUDE_CONFIG_DIR: root };
      const cli = join(root, "selected " + harness);
      writeFileSync(cli, '#!/bin/sh\nprintf "%s" "$HOME:$CODEX_HOME:$CLAUDE_CONFIG_DIR:$1"\n', {
        mode: 0o755,
      });
      const invoke = (...args) =>
        spawnSync(process.execPath, [adapter, ...args], { env, encoding: "utf8", timeout: 10000 });
      assert.notEqual(invoke(mode, "confirm").status, 0);
      env[key] = cli;
      const info = invoke("--version");
      check(info);
      assert(info.stdout.includes(version));
      const result = invoke(mode, "confirm");
      check(result);
      assert.equal(result.stdout, [root, root, root, "confirm"].join(":"));
      // Exercise the real protocol startup too: forwarding subcommands alone would
      // miss SDK startup resolving a default CLI in an optional dependency.
      const probe = join(root, harness + ".log");
      env.PROBE = probe;
      writeFileSync(cli, '#!/bin/sh\necho "$*" >> "$PROBE"\nexit 1\n');
      const child = spawn(process.execPath, [adapter], { env, cwd: root });
      const closed = once(child, "close");
      let diagnostic = "";
      child.stderr.on("data", (buf) => {
        diagnostic += buf.toString().slice(0, 300);
      });
      child.stdin.on("error", () => {});
      child.stdout.on("data", () => {});
      const request = (id, method, params) =>
        child.stdin.write(JSON.stringify({ id, jsonrpc: "2.0", method, params }) + "\n");
      request(1, "initialize", { protocolVersion: 1, clientCapabilities: {} });
      request(2, "session/new", { cwd: root, mcpServers: [] });
      try {
        for (
          let i = 0;
          i < 100 && child.exitCode === null && !readdirSync(root).includes(harness + ".log");
          i++
        )
          await delay(50);
        assert(readdirSync(root).includes(harness + ".log"), harness + ": " + diagnostic.slice(0, 800));
        assert.match(readFileSync(probe, "utf8"), harness === "codex" ? /app-server/ : /--/);
      } finally {
        child.kill("SIGKILL");
        await closed;
      }
    }
  }
  writeFileSync(join(dest, "bin", "codex-acp.mjs"), "wrong version");
  assert.notEqual(run("--verify").status, 0);
});

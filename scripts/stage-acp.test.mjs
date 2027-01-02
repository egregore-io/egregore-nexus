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
  await t.test("Claude automatic compaction leaves the reply in its own paragraph", () => {
    const adapter = readFileSync(join(dest, "bin", "claude-agent-acp.mjs"), "utf8");
    // ACP appends adjacent agent_message_chunk text verbatim, including the first reply.
    const notice = adapter.match(/text: ("[^"]*Compacting completed\.[^"]*")/);
    assert.ok(notice, "expected the staged Claude completion notice");
    const text = ["Compacting...", JSON.parse(notice[1]), "pap", "aya"].join("");
    assert.deepEqual(text.split("\n\n"), ["Compacting...", "Compacting completed.", "papaya"]);
  });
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

test("staged codex-acp and claude-agent-acp advertise and handle _session/steering", async (t) => {
  if (process.platform === "win32") return;
  const root = mkdtempSync(join(tmpdir(), "nexus-acp-steer-"));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const dest = join(root, "acp");
  const staged = spawnSync(process.execPath, [stage, "--dest", dest], {
    encoding: "utf8",
    timeout: 120000,
  });
  assert.equal(staged.status, 0, staged.stderr);

  // 1. Real staged codex-acp.mjs backed by a fake `codex app-server` stdio server.
  const fakeCodex = join(root, "fake-codex");
  const steerLog = join(root, "steer.jsonl");
  writeFileSync(
    fakeCodex,
    `#!${process.execPath}
const readline = require("node:readline");
const fs = require("node:fs");
const rl = readline.createInterface({ input: process.stdin });
const send = (obj) => process.stdout.write(JSON.stringify(obj) + "\\n");
let activeThread = null;
let activeTurn = null;
let steerCount = 0;
rl.on("line", (line) => {
  if (!line.trim()) return;
  const msg = JSON.parse(line);
  if (msg.method === "initialize") {
    send({ id: msg.id, result: { userAgent: "fake-codex" } });
  } else if (msg.method === "account/read") {
    send({ id: msg.id, result: { account: { type: "apiKey" }, requiresOpenaiAuth: false } });
  } else if (msg.method === "model/list") {
    send({ id: msg.id, result: { data: [{ id: "gpt-5.4", model: "gpt-5.4", displayName: "GPT-5.4", isDefault: true, supportedReasoningEfforts: [{ reasoningEffort: "medium", description: "medium" }], defaultReasoningEffort: "medium", inputModalities: ["text"] }], nextCursor: null } });
  } else if (msg.method === "collaborationMode/list") {
    send({ id: msg.id, result: { data: [] } });
  } else if (msg.method === "config/read") {
    send({ id: msg.id, result: { config: {} } });
  } else if (msg.method === "skills/list") {
    send({ id: msg.id, result: { data: [] } });
  } else if (msg.method === "thread/start") {
    activeThread = "thr_steer_1";
    send({ id: msg.id, result: { thread: { id: activeThread }, model: "gpt-5.4", reasoningEffort: "medium", approvalPolicy: "on-request", sandbox: { type: "workspaceWrite" }, cwd: process.cwd() } });
  } else if (msg.method === "turn/start") {
    activeTurn = "turn_1";
    send({ id: msg.id, result: { turn: { id: activeTurn, status: "inProgress", items: [], error: null } } });
    send({ method: "turn/started", params: { threadId: activeThread, turn: { id: activeTurn, status: "inProgress", items: [], error: null } } });
  } else if (msg.method === "turn/steer") {
    steerCount += 1;
    fs.appendFileSync(${JSON.stringify(steerLog)}, JSON.stringify(msg.params) + "\\n");
    if (steerCount === 1) {
      send({ id: msg.id, result: {} });
    } else {
      send({ id: msg.id, error: { code: -32600, message: "cannot steer a compact turn" } });
      send({ method: "turn/completed", params: { threadId: activeThread, turn: { id: activeTurn, status: "completed", items: [], error: null } } });
    }
  } else if (msg.id !== undefined) {
    send({ id: msg.id, result: {} });
  }
});
`,
    { mode: 0o755 },
  );

  const codexChild = spawn(process.execPath, [join(dest, "bin", "codex-acp.mjs")], {
    env: { ...process.env, HOME: root, CODEX_HOME: root, CODEX_PATH: fakeCodex },
    cwd: root,
  });
  t.after(() => codexChild.kill("SIGKILL"));

  const pending = new Map();
  let buf = "";
  codexChild.stdout.on("data", (chunk) => {
    buf += chunk.toString("utf8");
    let nl;
    while ((nl = buf.indexOf("\n")) !== -1) {
      const line = buf.slice(0, nl).trim();
      buf = buf.slice(nl + 1);
      if (!line) continue;
      const parsed = JSON.parse(line);
      if (parsed.id !== undefined && pending.has(parsed.id)) {
        const { resolve, reject } = pending.get(parsed.id);
        pending.delete(parsed.id);
        if (parsed.error) reject(new Error(parsed.error.message));
        else resolve(parsed.result);
      }
    }
  });
  let nextId = 1;
  const rpc = (method, params) =>
    new Promise((resolve, reject) => {
      const id = nextId++;
      pending.set(id, { resolve, reject });
      codexChild.stdin.write(JSON.stringify({ jsonrpc: "2.0", id, method, params }) + "\n");
    });

  const init = await rpc("initialize", { protocolVersion: 1, clientCapabilities: {} });
  assert.equal(init._meta?.steering?.supported, true, "codex-acp must advertise steering");

  const created = await rpc("session/new", { cwd: root, mcpServers: [] });
  const sid = created.sessionId;
  assert.equal(sid, "thr_steer_1");

  // Idle session -> promptRequired
  const idleSteer = await rpc("_session/steering", {
    sessionId: sid,
    prompt: [{ type: "text", text: "idle-msg" }],
  });
  assert.deepEqual(idleSteer, { outcome: "promptRequired" });

  // Active turn -> steered via Codex app-server turn/steer
  const promptPromise = rpc("session/prompt", {
    sessionId: sid,
    prompt: [{ type: "text", text: "initial-turn" }],
  });
  await delay(150);

  const midSteer = await rpc("_session/steering", {
    sessionId: sid,
    prompt: [{ type: "text", text: "steered mid-turn" }],
  });
  assert.deepEqual(midSteer, { outcome: "injected" });

  // Compaction refusal from app-server -> promptRequired fallback (never terminal error)
  const compactSteer = await rpc("_session/steering", {
    sessionId: sid,
    prompt: [{ type: "text", text: "during-compaction" }],
  });
  assert.deepEqual(compactSteer, { outcome: "promptRequired" });

  const promptRes = await promptPromise;
  assert.equal(promptRes.stopReason, "end_turn");

  const logged = readFileSync(steerLog, "utf8")
    .trim()
    .split("\n")
    .map((l) => JSON.parse(l));
  assert.equal(logged.length, 2);
  assert.equal(logged[0].threadId, "thr_steer_1");
  assert.equal(logged[0].expectedTurnId, "turn_1");
  assert.equal(logged[0].input[0].text, "steered mid-turn");

  // 2. Real staged claude-agent-acp.mjs advertises steering & returns promptRequired when idle.
  const fakeClaude = join(root, "fake-claude");
  writeFileSync(fakeClaude, "#!/bin/sh\nexit 0\n", { mode: 0o755 });
  const claudeChild = spawn(process.execPath, [join(dest, "bin", "claude-agent-acp.mjs")], {
    env: { ...process.env, HOME: root, CLAUDE_CONFIG_DIR: root, CLAUDE_CODE_EXECUTABLE: fakeClaude },
    cwd: root,
  });
  t.after(() => claudeChild.kill("SIGKILL"));

  const claudePending = new Map();
  let cbuf = "";
  claudeChild.stdout.on("data", (chunk) => {
    cbuf += chunk.toString("utf8");
    let nl;
    while ((nl = cbuf.indexOf("\n")) !== -1) {
      const line = cbuf.slice(0, nl).trim();
      cbuf = cbuf.slice(nl + 1);
      if (!line) continue;
      const parsed = JSON.parse(line);
      if (parsed.id !== undefined && claudePending.has(parsed.id)) {
        const { resolve, reject } = claudePending.get(parsed.id);
        claudePending.delete(parsed.id);
        if (parsed.error) reject(new Error(parsed.error.message));
        else resolve(parsed.result);
      }
    }
  });
  const claudeRpc = (method, params) =>
    new Promise((resolve, reject) => {
      const id = nextId++;
      claudePending.set(id, { resolve, reject });
      claudeChild.stdin.write(JSON.stringify({ jsonrpc: "2.0", id, method, params }) + "\n");
    });

  const claudeInit = await claudeRpc("initialize", { protocolVersion: 1, clientCapabilities: {} });
  assert.equal(claudeInit._meta?.steering?.supported, true, "claude-agent-acp must advertise steering");
  const claudeIdleSteer = await claudeRpc("_session/steering", {
    sessionId: "nonexistent",
    prompt: [{ type: "text", text: "idle-claude" }],
  });
  assert.deepEqual(claudeIdleSteer, { outcome: "promptRequired" });
});

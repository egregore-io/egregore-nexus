import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";

const PLUGIN_PATH = path.resolve(
  path.dirname(new URL(import.meta.url).pathname),
  "opencode_desktop_plugin.js",
);

async function loadFreshPlugin() {
  const url = pathToFileURL(PLUGIN_PATH).href + `?t=${Date.now()}_${Math.random()}`;
  const mod = await import(url);
  return mod.default;
}

function makeFakeBridgeScript(dir, scriptBody) {
  const scriptPath = path.join(dir, "fake-nexus.mjs");
  fs.writeFileSync(scriptPath, `#!/usr/bin/env node\n${scriptBody}\n`, { mode: 0o755 });
  return scriptPath;
}

function makeEventStream() {
  const queue = [];
  let waiter = null;
  let done = false;
  return {
    push(ev) {
      if (done) return;
      if (waiter) {
        const resolve = waiter;
        waiter = null;
        resolve({ value: ev, done: false });
      } else {
        queue.push(ev);
      }
    },
    close() {
      done = true;
      if (waiter) {
        const resolve = waiter;
        waiter = null;
        resolve({ value: undefined, done: true });
      }
    },
    subscribe() {
      return {
        [Symbol.asyncIterator]() {
          return {
            next() {
              if (queue.length > 0) {
                return Promise.resolve({ value: queue.shift(), done: false });
              }
              if (done) {
                return Promise.resolve({ value: undefined, done: true });
              }
              return new Promise((resolve) => {
                waiter = resolve;
              });
            },
          };
        },
      };
    },
  };
}

async function waitFor(fn, timeoutMs = 4000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const val = fn();
    if (val) return val;
    await new Promise((r) => setTimeout(r, 20));
  }
  throw new Error("timed out waiting for condition");
}

test("ignores session.deleted and re-discovers session after prompt error", async () => {
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "oc-plugin-test-1-"));
  const repliesFile = path.join(tmp, "replies.jsonl");
  const fakeBin = makeFakeBridgeScript(
    tmp,
    `
import fs from "node:fs";
import readline from "node:readline";
const repliesPath = ${JSON.stringify(repliesFile)};
const rl = readline.createInterface({ input: process.stdin });
let step = 0;
function sendBatch(id, text) {
  process.stdout.write(JSON.stringify({ type: "batch", batchId: id, text }) + "\\n");
}
rl.on("line", (line) => {
  fs.appendFileSync(repliesPath, line + "\\n");
  step += 1;
  if (step === 1) {
    sendBatch("b2", "retry-after-prompt-error");
  }
});
// Emit first batch after a brief pause so test can push session.deleted first.
setTimeout(() => sendBatch("b1", "first-attempt"), 120);
`,
  );

  const cfgPath = path.join(tmp, "nexus-desktop.json");
  fs.writeFileSync(
    cfgPath,
    JSON.stringify({
      name: "desk-oc-1",
      project: "default",
      clientKey: "mcp:desk-oc-1",
      nexusBin: fakeBin,
    }),
  );

  const prevCfg = process.env.NEXUS_DESKTOP_CONFIG;
  const prevUrl = process.env.NEXUS_OPENCODE_BRIDGE_URL;
  process.env.NEXUS_DESKTOP_CONFIG = cfgPath;
  delete process.env.NEXUS_OPENCODE_BRIDGE_URL;

  const events = makeEventStream();
  let listCalls = 0;
  const promptedSessions = [];
  const ctx = {
    location: { directory: tmp },
    event: { subscribe: () => events.subscribe() },
    session: {
      list: async () => {
        listCalls += 1;
        if (listCalls === 1) {
          return { data: [{ id: "ses_initial", time: { updated: 100 } }] };
        }
        return { data: [{ id: "ses_recovered", time: { updated: 200 } }] };
      },
      prompt: async ({ sessionID }) => {
        promptedSessions.push(sessionID);
        if (sessionID === "ses_initial" || sessionID === "ses_deleted_other") {
          throw new Error(`session ${sessionID} not found`);
        }
      },
    },
  };

  try {
    const plugin = await loadFreshPlugin();
    await plugin.setup(ctx);
    // Emit session.deleted for another session; plugin must NOT adopt ses_deleted_other.
    events.push({ type: "session.deleted", data: { info: { id: "ses_deleted_other" } } });

    const replies = await waitFor(() => {
      if (!fs.existsSync(repliesFile)) return null;
      const lines = fs
        .readFileSync(repliesFile, "utf8")
        .trim()
        .split("\n")
        .filter(Boolean)
        .map((l) => JSON.parse(l));
      return lines.length >= 2 ? lines : null;
    });

    assert.equal(promptedSessions[0], "ses_initial", "must ignore session.deleted and not adopt deleted id");
    assert.equal(replies[0].type, "nack");
    assert.equal(replies[0].batchId, "b1");
    assert.equal(
      promptedSessions[1],
      "ses_recovered",
      "must clear activeSessionId on prompt error and re-discover via session.list()",
    );
    assert.equal(replies[1].type, "ack");
    assert.equal(replies[1].batchId, "b2");
  } finally {
    events.push({ type: "location.shutdown" });
    events.close();
    if (prevCfg === undefined) delete process.env.NEXUS_DESKTOP_CONFIG;
    else process.env.NEXUS_DESKTOP_CONFIG = prevCfg;
    if (prevUrl !== undefined) process.env.NEXUS_OPENCODE_BRIDGE_URL = prevUrl;
    await new Promise((r) => setTimeout(r, 100));
    fs.rmSync(tmp, { recursive: true, force: true });
  }
});

test("guards against duplicate bridge spawns across multiple directories when cfg.directory is omitted", async () => {
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "oc-plugin-test-2-"));
  const spawnLog = path.join(tmp, "spawns.log");
  const fakeBin = makeFakeBridgeScript(
    tmp,
    `
import fs from "node:fs";
fs.appendFileSync(${JSON.stringify(spawnLog)}, process.pid + "\\n");
process.stdin.resume();
process.stdin.on("end", () => process.exit(0));
`,
  );

  const cfgPath = path.join(tmp, "nexus-desktop.json");
  fs.writeFileSync(
    cfgPath,
    JSON.stringify({
      name: "desk-oc-dup",
      project: "default",
      clientKey: "mcp:desk-oc-dup",
      nexusBin: fakeBin,
    }),
  );

  const prevCfg = process.env.NEXUS_DESKTOP_CONFIG;
  const prevUrl = process.env.NEXUS_OPENCODE_BRIDGE_URL;
  process.env.NEXUS_DESKTOP_CONFIG = cfgPath;
  delete process.env.NEXUS_OPENCODE_BRIDGE_URL;

  const firstEvent = makeEventStream();
  const secondEvent = makeEventStream();
  const thirdEvent = makeEventStream();

  const makeCtx = (dir, ev) => ({
    location: { directory: dir },
    event: { subscribe: () => ev.subscribe() },
    session: {
      list: async () => ({ data: [{ id: "ses_1", time: { updated: 1 } }] }),
      prompt: async () => {},
    },
  });

  try {
    const plugin = await loadFreshPlugin();
    await plugin.setup(makeCtx(path.join(tmp, "dir-a"), firstEvent));
    await plugin.setup(makeCtx(path.join(tmp, "dir-b"), secondEvent));

    await waitFor(() => fs.existsSync(spawnLog) && fs.readFileSync(spawnLog, "utf8").trim().length > 0);
    await new Promise((r) => setTimeout(r, 150));

    const spawnsBeforeShutdown = fs.readFileSync(spawnLog, "utf8").trim().split("\n").filter(Boolean);
    assert.equal(
      spawnsBeforeShutdown.length,
      1,
      `expected single bridge spawn across 2 directories, got ${spawnsBeforeShutdown.length}`,
    );

    // After the owner shuts down, a new setup call should be allowed to spawn cleanly.
    firstEvent.push({ type: "location.shutdown" });
    await new Promise((r) => setTimeout(r, 100));
    await plugin.setup(makeCtx(path.join(tmp, "dir-c"), thirdEvent));
    const spawnsAfterShutdown = await waitFor(() => {
      const rows = fs.readFileSync(spawnLog, "utf8").trim().split("\n").filter(Boolean);
      return rows.length >= 2 ? rows : null;
    });
    assert.equal(spawnsAfterShutdown.length, 2);
  } finally {
    firstEvent.push({ type: "location.shutdown" });
    secondEvent.push({ type: "location.shutdown" });
    thirdEvent.push({ type: "location.shutdown" });
    firstEvent.close();
    secondEvent.close();
    thirdEvent.close();
    if (prevCfg === undefined) delete process.env.NEXUS_DESKTOP_CONFIG;
    else process.env.NEXUS_DESKTOP_CONFIG = prevCfg;
    if (prevUrl !== undefined) process.env.NEXUS_OPENCODE_BRIDGE_URL = prevUrl;
    await new Promise((r) => setTimeout(r, 100));
    fs.rmSync(tmp, { recursive: true, force: true });
  }
});

test("inflight chain has defensive .catch and keeps processing after unexpected throw", async () => {
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "oc-plugin-test-6-"));
  const repliesFile = path.join(tmp, "replies.jsonl");
  const fakeBin = makeFakeBridgeScript(
    tmp,
    `
import fs from "node:fs";
import readline from "node:readline";
const repliesPath = ${JSON.stringify(repliesFile)};
const rl = readline.createInterface({ input: process.stdin });
rl.on("line", (line) => fs.appendFileSync(repliesPath, line + "\\n"));
process.stdout.write(JSON.stringify({ type: "batch", batchId: "b_crash", text: "boom" }) + "\\n");
process.stdout.write(JSON.stringify({ type: "batch", batchId: "b_next", text: "still-works" }) + "\\n");
`,
  );

  const cfgPath = path.join(tmp, "nexus-desktop.json");
  fs.writeFileSync(
    cfgPath,
    JSON.stringify({
      name: "desk-oc-catch",
      project: "default",
      clientKey: "mcp:desk-oc-catch",
      nexusBin: fakeBin,
    }),
  );

  const prevCfg = process.env.NEXUS_DESKTOP_CONFIG;
  const prevUrl = process.env.NEXUS_OPENCODE_BRIDGE_URL;
  process.env.NEXUS_DESKTOP_CONFIG = cfgPath;
  delete process.env.NEXUS_OPENCODE_BRIDGE_URL;

  const ev = makeEventStream();
  const unhandled = [];
  const onUnhandled = (err) => unhandled.push(err);
  process.on("unhandledRejection", onUnhandled);

  let promptCalls = 0;
  // Simulate an error object whose .message getter itself throws inside catch(err) -> escapes handleBridgeLine!
  const hostileErr = {
    get message() {
      throw new Error("hostile error getter");
    },
  };

  const ctx = {
    location: { directory: tmp },
    event: { subscribe: () => ev.subscribe() },
    session: {
      list: async () => ({ data: [{ id: "ses_ok", time: { updated: 1 } }] }),
      prompt: async () => {
        promptCalls += 1;
        if (promptCalls === 1) throw hostileErr;
      },
    },
  };

  try {
    const plugin = await loadFreshPlugin();
    await plugin.setup(ctx);

    const replies = await waitFor(() => {
      if (!fs.existsSync(repliesFile)) return null;
      const lines = fs
        .readFileSync(repliesFile, "utf8")
        .trim()
        .split("\n")
        .filter(Boolean)
        .map((l) => JSON.parse(l));
      return lines.some((l) => l.batchId === "b_next") ? lines : null;
    });

    assert.equal(unhandled.length, 0, `unexpected unhandledRejection: ${unhandled}`);
    assert.ok(
      replies.some((l) => l.type === "ack" && l.batchId === "b_next"),
      "subsequent batch must still be processed and acked after unexpected rejection",
    );
  } finally {
    process.off("unhandledRejection", onUnhandled);
    ev.push({ type: "location.shutdown" });
    ev.close();
    if (prevCfg === undefined) delete process.env.NEXUS_DESKTOP_CONFIG;
    else process.env.NEXUS_DESKTOP_CONFIG = prevCfg;
    if (prevUrl !== undefined) process.env.NEXUS_OPENCODE_BRIDGE_URL = prevUrl;
    await new Promise((r) => setTimeout(r, 100));
    fs.rmSync(tmp, { recursive: true, force: true });
  }
});

test("session.deleted for active session clears activeSessionId and re-discovers via list()", async () => {
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "oc-plugin-test-1b-"));
  const repliesFile = path.join(tmp, "replies.jsonl");
  const fakeBin = makeFakeBridgeScript(
    tmp,
    `
import fs from "node:fs";
import readline from "node:readline";
const repliesPath = ${JSON.stringify(repliesFile)};
const rl = readline.createInterface({ input: process.stdin });
rl.on("line", (line) => fs.appendFileSync(repliesPath, line + "\\n"));
setTimeout(() => {
  process.stdout.write(JSON.stringify({ type: "batch", batchId: "b_after_del", text: "hi" }) + "\\n");
}, 120);
`,
  );

  const cfgPath = path.join(tmp, "nexus-desktop.json");
  fs.writeFileSync(
    cfgPath,
    JSON.stringify({
      name: "desk-oc-1b",
      project: "default",
      clientKey: "mcp:desk-oc-1b",
      nexusBin: fakeBin,
    }),
  );

  const prevCfg = process.env.NEXUS_DESKTOP_CONFIG;
  const prevUrl = process.env.NEXUS_OPENCODE_BRIDGE_URL;
  process.env.NEXUS_DESKTOP_CONFIG = cfgPath;
  delete process.env.NEXUS_OPENCODE_BRIDGE_URL;

  const events = makeEventStream();
  let listCalls = 0;
  const promptedSessions = [];
  const ctx = {
    location: { directory: tmp },
    event: { subscribe: () => events.subscribe() },
    session: {
      list: async () => {
        listCalls += 1;
        return listCalls === 1
          ? { data: [{ id: "ses_old", time: { updated: 100 } }] }
          : { data: [{ id: "ses_new", time: { updated: 200 } }] };
      },
      prompt: async ({ sessionID }) => {
        promptedSessions.push(sessionID);
      },
    },
  };

  try {
    const plugin = await loadFreshPlugin();
    await plugin.setup(ctx);
    events.push({ type: "session.deleted", data: { info: { id: "ses_old" } } });

    const replies = await waitFor(() => {
      if (!fs.existsSync(repliesFile)) return null;
      const lines = fs
        .readFileSync(repliesFile, "utf8")
        .trim()
        .split("\n")
        .filter(Boolean)
        .map((l) => JSON.parse(l));
      return lines.length >= 1 ? lines : null;
    });

    assert.deepEqual(promptedSessions, ["ses_new"]);
    assert.equal(replies[0].type, "ack");
    assert.equal(replies[0].batchId, "b_after_del");
  } finally {
    events.push({ type: "location.shutdown" });
    events.close();
    if (prevCfg === undefined) delete process.env.NEXUS_DESKTOP_CONFIG;
    else process.env.NEXUS_DESKTOP_CONFIG = prevCfg;
    if (prevUrl !== undefined) process.env.NEXUS_OPENCODE_BRIDGE_URL = prevUrl;
    await new Promise((r) => setTimeout(r, 100));
    fs.rmSync(tmp, { recursive: true, force: true });
  }
});

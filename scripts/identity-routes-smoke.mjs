#!/usr/bin/env node
// Real-binary check of identities and routes: builds nexus and the Gateway, starts both in a
// temporary home on a free port, and drives them through the CLI and the JavaScript SDK.
// No AI program is started. Run it in a disposable machine: an operator shell is required.
import assert from "node:assert/strict";
import { execFileSync, spawn, spawnSync } from "node:child_process";
import { existsSync, readFileSync } from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { delimiter, dirname, join, resolve } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";

const root = resolve(dirname(fileURLToPath(import.meta.url)), "..");
if (process.argv.includes("--help")) {
  console.log("Usage: node scripts/identity-routes-smoke.mjs [--binary <nexus>]");
  process.exit(0);
}
const at = process.argv.indexOf("--binary");
const target = process.env.CARGO_TARGET_DIR ?? join(root, "core/target");
const binary = at > 0 ? resolve(process.argv[at + 1]) : join(target, "debug/nexus");
const run = (program, args, cwd = root) => execFileSync(program, args, { cwd, stdio: ["ignore", "ignore", "inherit"] });

if (at < 0) run("cargo", ["build", "--manifest-path", "core/Cargo.toml", "-p", "egregore-nexus", "--bin", "nexus"]);
if (!existsSync(join(root, "gateway/node_modules"))) {
  const install = ["--dir", "gateway", "install", "--frozen-lockfile", "--ignore-scripts"];
  if (spawnSync("pnpm", ["--version"]).status === 0) run("pnpm", install);
  else run("npx", ["--yes", "pnpm@11.5.0", ...install]);
}
run("node", ["scripts/build-gateway-package.mjs"], join(root, "gateway"));
if (!existsSync(join(root, "sdk/javascript/node_modules"))) run("npm", ["ci", "--ignore-scripts"], join(root, "sdk/javascript"));

// A Unix socket path must stay short, so not under a long TMPDIR.
const home = await mkdtemp(join(process.platform === "win32" ? tmpdir() : "/tmp", "nexus-ids-"));
const port = await new Promise((done, fail) => {
  const probe = createServer().once("error", fail).listen(0, "127.0.0.1", () => {
    const { port: free } = probe.address();
    probe.close(() => done(free));
  });
});
const env = Object.fromEntries(Object.entries(process.env).filter(([key]) => !key.startsWith("NEXUS_")));
Object.assign(env, {
  NEXUS_HOME: home, NEXUS_NO_AUTOSTART: "1", NEXUS_PROXY_ENABLED: "0",
  NEXUS_GATEWAY_PORT: String(port), NEXUS_GATEWAY_DISCOVERY: "write", NEXUS_GATEWAY_PACKAGE_DIR: join(root, "gateway"),
  PATH: dirname(binary) + delimiter + process.env.PATH,
});
const children = [];
const start = (program, args) => {
  const child = spawn(program, args, { cwd: root, env, stdio: ["ignore", "inherit", "inherit"] });
  children.push(child);
  return child;
};
async function until(what, check) {
  let last;
  for (let tries = 0; tries < 200; tries += 1) {
    try { const value = await check(); if (value) return value; } catch (error) { last = error; }
    await sleep(150);
  }
  throw new Error(`timed out waiting for ${what}`, { cause: last });
}
/** Run the CLI as the operator, or as a registered agent. */
function nexus(args, { as, input } = {}) {
  const result = spawnSync("nexus", args, { env: { ...env, ...as }, input: input ?? "", encoding: "utf8", timeout: 30_000 });
  return { ...result, json: () => { assert.equal(result.status, 0, `${args.join(" ")}: ${result.stderr}`); return JSON.parse(result.stdout); } };
}
const identity = name => ({ NEXUS_NAME: name, NEXUS_CLIENT_KEY: `key-${name}`, NEXUS_PROJECT: "default", NEXUS_AGENT: "other" });
const step = text => console.log(`ok  ${text}`);

try {
  start(binary, ["daemon", "run"]);
  await until("the daemon", () => nexus(["whoami", "--json"]).json());
  start(process.execPath, ["gateway/scripts/gateway-serve-impl.mjs", "--api-only", "--discovery=write"]);
  const discovery = await until("the Gateway", async () => {
    const found = JSON.parse(readFileSync(join(home, "gateway.json"), "utf8"));
    return (await fetch(`${found.url}/api/v1/health/live`)).ok && found;
  });

  const [review, ben] = [identity("review"), identity("ben")];
  for (const name of ["review", "ben"]) {
    nexus(["register", "--name", name, "--kind", "agent", "--agent", "other", "--client-key", `key-${name}`, "--json"], { as: identity(name) }).json();
  }
  nexus(["thread", "new", "review"], { as: ben });
  nexus(["thread", "new", "operator"], { as: ben });

  const { Client } = await import("../sdk/javascript/src/index.mjs");
  const { bindIdentities } = await import("../sdk/javascript/src/identities.mjs");
  const { callDaemonQuery } = await import("../gateway/src/server/daemon/ipcQuery.mjs");
  const { token } = await callDaemonQuery("local.operator.token", null, {
    nexusHome: home,
    caller: { name: "operator", project: "default", sessionId: "local-operator", runtimeId: "local-operator", kind: "human", locality: "local", tier: "admin" },
  });
  const operator = new Client(discovery.url, token);
  /** The standalone module over an agent's own local credentials. */
  const asAgent = name => bindIdentities(async (method, path, { query, body } = {}) => {
    const url = new URL(`${discovery.url}/api/v1${path}`);
    for (const [key, value] of Object.entries(query ?? {})) url.searchParams.set(key, value);
    const response = await fetch(url, {
      method, body: body && JSON.stringify(body),
      headers: { "content-type": "application/json", "x-nexus-local-ipc-token": discovery.localBusToken, "x-nexus-client-key": `key-${name}` },
    });
    const answer = await response.json();
    if (!response.ok) throw Object.assign(new Error(answer.error.message), answer.error);
    return answer;
  });

  const person = await operator.identities.operator();
  assert.match(person.id, /^h_[0-9a-f]{32}$/u);
  assert.equal(person.node.local, true);
  assert.deepEqual(await operator.identities.whoAmI(), person);
  assert.deepEqual(await asAgent("review").identities.operator(), person);
  assert.equal(nexus(["whoami", "--json"]).json().id, person.id);
  step("the operator has one durable ID, for itself, for an agent and in whoami");

  const me = await asAgent("review").identities.whoAmI();
  assert.equal(me.kind, "agent");
  assert.equal(nexus(["whoami", "--json"], { as: review }).json().id, me.id);
  await assert.rejects(asAgent("stranger").identities.whoAmI(), error => error.code === "unauthorized");
  step("an agent is who its credential says; an unknown credential is refused");

  const both = await operator.identities.resolve("review");
  assert.equal(both.status, "ambiguous");
  assert.deepEqual(both.choices.map(route => route.kind).sort(), ["agent", "thread"]);
  assert.equal(nexus(["resolve", "review"]).status, 1);
  assert.equal(nexus(["resolve", "review", "--kind", "agent", "--json"]).json().route.id, me.id);
  assert.equal(nexus(["resolve", me.id, "--json"], { as: ben }).json().route.name, "review");
  assert.equal((await operator.identities.resolve("operator")).status, "ambiguous");
  assert.deepEqual((await operator.identities.resolve("operator", { kind: "person" })).route, person);
  assert.equal((await operator.identities.resolve("nobody")).status, "not_found");
  assert.equal(nexus(["resolve", "nobody"]).status, 1);
  const listed = [];
  for await (const route of operator.identities) listed.push(route.id);
  assert.ok([person.id, me.id].every(id => listed.includes(id)));
  step("a thread and an agent of one name are both returned, in the SDK and the CLI");

  const received = async (reader, text) => until(`"${text}"`, async () =>
    (await operator.messaging.dmHistory(reader, { limit: 20 })).some(row => row.body === text));
  const route = (await operator.identities.resolve("review", { kind: "agent" })).route;
  nexus(["rename", "reviewer"], { as: review });
  const current = (await operator.identities.resolve({ id: route.id, node: route.node })).route;
  assert.equal(current.name, "reviewer");
  await operator.send(route, "after the rename", { idempotencyKey: "once" });
  await received("reviewer", "after the rename");
  const thread = (await operator.identities.resolve("review", { kind: "thread" })).route;
  const posts = await operator.messaging.threadHistory("review");
  assert.ok(!posts.some(row => row.body === "after the rename"), "a message to an agent never lands in a thread");
  await operator.send(thread, "to the thread");
  await until("the thread post", async () => (await operator.messaging.threadHistory("review")).some(row => row.body === "to the thread"));
  step("a route sends by ID after a rename, to the agent or to the thread it names");

  const command = await operator.sendCommand(person, { forAgent: current });
  const answered = nexus(command.argv.slice(1), { as: review, input: "answer for the operator" });
  assert.equal(answered.status, 0, answered.stderr);
  const row = await until("the answer", async () =>
    (await operator.messaging.dmHistory("reviewer", { limit: 20 })).find(entry => entry.body === "answer for the operator"));
  assert.equal(row.fromAgentId ?? me.id, me.id);
  assert.ok(!(await operator.messaging.threadHistory("operator")).some(entry => entry.body === "answer for the operator"));
  step("an agent's send command reaches the operator, not the thread called operator");
  await operator.close();
  console.log("all identity route checks passed");
} finally {
  for (const child of children.reverse()) child.kill("SIGTERM");
  await Promise.all(children.map(child => child.exitCode === null && Promise.race([new Promise(done => child.once("exit", done)), sleep(8_000)])));
  await rm(home, { recursive: true, force: true });
}

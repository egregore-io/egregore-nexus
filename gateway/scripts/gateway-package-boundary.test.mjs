// Qualification supplies actual build/native artifacts. This test never builds or installs them.
import assert from "node:assert/strict";
import { cpSync, existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { isBuiltin } from "node:module";
import { tmpdir } from "node:os";
import { basename, delimiter, dirname, join, resolve } from "node:path";
import { spawn } from "node:child_process";
import test from "node:test";

const nativePackages = ["@libsql/linux-x64-gnu", "@libsql/linux-arm64-gnu", "@libsql/darwin-x64", "@libsql/darwin-arm64", "@libsql/win32-x64-msvc"];
const buildRoot = process.env.NEXUS_GATEWAY_BOUNDARY_BUILD_ROOT;
const nativeRoot = process.env.NEXUS_GATEWAY_BOUNDARY_NATIVE_ROOT;
const configured = Boolean(buildRoot || nativeRoot);

const guard = String.raw`
import Module, { isBuiltin } from "node:module";
import net from "node:net";
import { appendFileSync, realpathSync } from "node:fs";
import { isAbsolute, join, relative, sep } from "node:path";
const root = realpathSync(process.env.NEXUS_BOUNDARY_ROOT);
const inside = path => { const rel = relative(root, path); return rel !== ".." && !rel.startsWith(".." + sep) && !isAbsolute(rel); };
const refuse = message => { appendFileSync(join(root, "violations.log"), message + "\n"); throw new Error(message); };
const original = Module._resolveFilename;
Module._resolveFilename = function(...args) {
  const found = original.apply(this, args);
  if (!isBuiltin(found) && !inside(realpathSync(found))) refuse("module escaped isolated package: " + found);
  return found;
};
const loopback = host => typeof host === "string" && (/^127(?:\.[0-9]{1,3}){3}$/.test(host) || host === "::1" || host === "[::1]");
const connect = net.Socket.prototype.connect;
net.Socket.prototype.connect = function(...args) {
  let normalized = args; while (Array.isArray(normalized[0])) normalized = normalized[0];
  const options = normalized[0];
  if (typeof options === "object" && options?.path) {
    if (!inside(resolvePath(options.path))) refuse("socket escaped isolated package");
  } else {
    const host = typeof options === "object" ? options?.host : normalized[1];
    if (!loopback(host)) refuse("non-loopback socket refused");
  }
  return connect.apply(this, args);
};
function resolvePath(path) { return isAbsolute(path) ? path : join(process.cwd(), path); }
const fetch = globalThis.fetch;
globalThis.fetch = (input, init) => {
  const url = new URL(input instanceof Request ? input.url : input);
  if (!loopback(url.hostname)) refuse("non-loopback fetch refused");
  return fetch(input, init);
};
`;
const loader = String.raw`
import { appendFileSync, realpathSync } from "node:fs";
import { isAbsolute, join, relative, sep } from "node:path";
import { fileURLToPath } from "node:url";
const root = realpathSync(process.env.NEXUS_BOUNDARY_ROOT);
export async function resolve(specifier, context, nextResolve) {
  const result = await nextResolve(specifier, context);
  if (result.url.startsWith("file:")) {
    const path = realpathSync(fileURLToPath(result.url)), rel = relative(root, path);
    if (rel === ".." || rel.startsWith(".." + sep) || isAbsolute(rel)) {
      appendFileSync(join(root, "violations.log"), "ESM escaped isolated package: " + path + "\n");
      throw new Error("ESM escaped isolated package");
    }
  }
  return result;
}
`;
const probe = String.raw`
import assert from "node:assert/strict";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { Worker } from "node:worker_threads";
const root = process.env.NEXUS_BOUNDARY_ROOT;
const directory = join(root, "package/dist-gateway");
const entry = pathToFileURL(join(directory, "headless.mjs"));
const workerEntry = pathToFileURL(join(directory, "sqlite-worker.mjs"));
const config = { url: process.env.NEXUS_GATEWAY_DB };
async function database() {
  const worker = new Worker(workerEntry, { workerData: config });
  let nextId = 0, failure; const pending = new Map();
  worker.on("message", reply => { const promise = pending.get(reply.id); if (!promise) return; pending.delete(reply.id); clearTimeout(promise.timer);
    reply.error ? promise.reject(Object.assign(new Error(reply.error.message), reply.error)) : promise.resolve(reply.value); });
  worker.on("error", error => { failure = error; for (const promise of pending.values()) { clearTimeout(promise.timer); promise.reject(error); } pending.clear(); });
  const exited = new Promise(resolveExit => worker.once("exit", code => { for (const promise of pending.values()) { clearTimeout(promise.timer); promise.reject(new Error("worker exited")); } pending.clear(); resolveExit(code); }));
  const call = (operation, args = [], inTransaction = false) => {
    if (failure) return Promise.reject(failure);
    const id = ++nextId;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => { pending.delete(id); reject(new Error("worker SQL deadline")); void worker.terminate(); }, 5000);
      pending.set(id, { resolve, reject, timer }); worker.postMessage({ id, operation, args, inTransaction });
    });
  };
  return { call, async close() { await call("close"); assert.equal(await exited, 0); }, async abort() { await worker.terminate(); } };
}
const gateway = await import(entry);
if (process.argv[2] === "missing-worker") {
  // The default process store uses ThreadClient; migrateHeadlessGatewayStore intentionally
  // uses a direct client and would not prove refusal of a missing packaged worker.
  await assert.rejects(() => gateway.createHeadlessGatewayServer(), error => /worker|module/i.test(error.message));
  await gateway.closeGatewayStore().catch(() => undefined);
  console.log("BOUNDARY_RESULT " + JSON.stringify({ missingWorkerRefused: true }));
} else {
  // Establish the real Gateway schema before adding our SQL fixture table. A
  // foreign non-empty database must still be refused by production migration.
  const server = await gateway.createHeadlessGatewayServer();
  let db = await database();
  try {
    await db.call("execute", ["CREATE TABLE boundary_fixture (id INTEGER PRIMARY KEY, value TEXT UNIQUE)"]);
    await db.call("batch", [["INSERT INTO boundary_fixture VALUES (1,'seed')"], "write"]);
    await db.call("begin", ["write"]);
    await db.call("execute", ["INSERT INTO boundary_fixture VALUES (2,'rolled-back')"], true);
    await db.call("rollback", [], true);
    await db.call("begin", ["write"]);
    await db.call("execute", ["INSERT INTO boundary_fixture VALUES (3,'retained')"], true);
    await db.call("commit", [], true);
    await assert.rejects(() => db.call("execute", ["INSERT INTO boundary_fixture VALUES (1,'duplicate')"]));
    assert.deepEqual((await db.call("execute", ["SELECT value FROM boundary_fixture ORDER BY id"])).rows, [["seed"], ["retained"]]);
    await db.close(); db = undefined;
  } finally { if (db) await db.abort(); }
  try {
    await new Promise((ready, reject) => { server.once("error", reject); server.listen(0, "127.0.0.1", ready); });
    const origin = "http://127.0.0.1:" + server.address().port;
    const response = await fetch(origin + "/api/v1/health", { signal: AbortSignal.timeout(5000) });
    assert.equal(response.status, 200); const health = await response.json();
    assert.equal(health.status, "ok"); assert.equal(health.store, "gateway");
    assert.equal((await fetch(origin + "/api/v1/health/live", { signal: AbortSignal.timeout(5000) })).status, 200);
    assert.equal((await fetch(origin + "/", { signal: AbortSignal.timeout(5000) })).status, 404);
  } finally { await server.shutdown(); await gateway.closeGatewayStore(); }
  db = await database();
  try {
    assert.deepEqual((await db.call("execute", ["SELECT value FROM boundary_fixture ORDER BY id"])).rows, [["seed"], ["retained"]]);
    assert.deepEqual((await db.call("execute", ["SELECT count(*) FROM sqlite_master WHERE type='table' AND name='identities'"])).rows, [[1]]);
    assert.deepEqual((await db.call("execute", ["PRAGMA integrity_check"])).rows, [["ok"]]);
    await db.close(); db = undefined;
  } finally { if (db) await db.abort(); }
  console.log("BOUNDARY_RESULT " + JSON.stringify({ http: true, sql: true, reopened: true, gracefulShutdown: true }));
}
`;

function launch(root, mode) {
  const home = join(root, mode); mkdirSync(home);
  return new Promise((resolveRun, reject) => {
    const child = spawn(process.execPath, ["--no-global-search-paths", "--experimental-loader", join(root, "loader.mjs"),
      "--import", join(root, "guard.mjs"), join(root, "probe.mjs"), mode], {
      cwd: root, windowsHide: true, detached: process.platform !== "win32", stdio: ["ignore", "pipe", "pipe"],
      env: { PATH: [dirname(process.execPath), ...(process.platform === "win32"
        ? [join(process.env.SystemRoot ?? "C:\\Windows", "System32")]
        : ["/usr/bin", "/bin", "/usr/sbin", "/sbin"])].join(delimiter), HOME: home, USERPROFILE: home,
        ...(process.env.SystemRoot ? { SystemRoot: process.env.SystemRoot } : {}),
        NEXUS_BOUNDARY_ROOT: root, NEXUS_HOME: home, NEXUS_GATEWAY_DB: `file:${join(home, "gateway.db")}`,
        NEXUS_WEB_AUTH_MODE: "local-operator", NEXUS_NO_AUTOSTART: "1", NEXUS_PEER_RELAY: "0", NODE_PATH: "", NODE_OPTIONS: "" },
    });
    let stdout = "", stderr = "", size = 0, failure;
    const stop = message => {
      failure ??= new Error(message);
      if (process.platform !== "win32" && child.pid) { try { process.kill(-child.pid, "SIGKILL"); } catch { child.kill("SIGKILL"); } }
      else child.kill("SIGKILL");
    };
    const timer = setTimeout(() => stop("isolated Gateway fixture exceeded 25s"), 25_000);
    child.stdout.on("data", chunk => { size += chunk.length; if (size > 512 * 1024) stop("isolated Gateway output exceeded budget"); else stdout += chunk; });
    child.stderr.on("data", chunk => { size += chunk.length; if (size > 512 * 1024) stop("isolated Gateway output exceeded budget"); else stderr += chunk; });
    child.once("error", error => { failure = error; });
    child.once("close", code => { clearTimeout(timer); failure ? reject(failure) : resolveRun({ code, stdout, stderr }); });
  });
}

test("packaged headless HTTP and SQL worker need only bundled JS and the selected native addon", { skip: !configured, timeout: 60_000 }, async () => {
  assert.ok(buildRoot && nativeRoot, "qualification must supply BOTH Gateway build and selected native roots");
  const artifacts = existsSync(join(buildRoot, "dist-gateway/headless.mjs")) ? join(buildRoot, "dist-gateway") : resolve(buildRoot);
  const meta = JSON.parse(readFileSync(join(artifacts, "build-meta.json")));
  assert.deepEqual(Object.keys(meta.outputs).map(path => basename(path)).sort(), ["headless.mjs", "sqlite-worker.mjs"]);
  for (const path of Object.keys(meta.inputs)) {
    assert.doesNotMatch(path.replaceAll("\\", "/"), /(?:^|\/)node_modules\/(?:react(?:-dom)?|@tanstack)\/|(?:^|\/)src\/(?:app|modules|routes|shared\/ui)\//);
  }
  for (const output of Object.values(meta.outputs)) for (const item of output.imports) {
    assert.equal(item.external, true); assert.ok(isBuiltin(item.path) || nativePackages.includes(item.path), `unexpected external import ${item.path}`);
  }
  for (const file of ["headless.mjs", "sqlite-worker.mjs"]) {
    const bytes = readFileSync(join(artifacts, file), "utf8")
      .replace(/\/\*[\s\S]*?\*\//g, "").replace(/^\s*\/\/.*$/gm, "");
    assert.doesNotMatch(bytes, /(?:\b(?:import|require|__require)\s*\(\s*["']|\bfrom\s*["'])(?:react(?:-dom)?(?:\/|["'])|@tanstack\/|@modelcontextprotocol\/sdk)/);
  }
  const notices = readFileSync(join(artifacts, "THIRD_PARTY_NOTICES.txt"), "utf8");
  assert.ok(notices.length > 100); assert.match(notices, /libsql/i);
  const manifest = JSON.parse(readFileSync(join(nativeRoot, "package.json")));
  assert.ok(nativePackages.includes(manifest.name));
  assert.deepEqual(manifest.os, [process.platform]); assert.deepEqual(manifest.cpu, [process.arch]);
  const selected = process.platform === "linux" ? `@libsql/linux-${process.arch}-gnu`
    : process.platform === "win32" ? "@libsql/win32-x64-msvc" : `@libsql/darwin-${process.arch}`;
  assert.equal(manifest.name, selected);
  assert.equal(manifest.version, "0.5.29");
  if (process.platform === "linux") {
    assert.ok(process.report.getReport().header.glibcVersionRuntime);
    if (manifest.libc !== undefined) assert.deepEqual(manifest.libc, ["glibc"]);
  }
  const root = realpathSync(mkdtempSync(join(tmpdir(), "nexus-gateway-boundary-")));
  try {
    const packaged = join(root, "package"), dist = join(packaged, "dist-gateway"); mkdirSync(dist, { recursive: true });
    writeFileSync(join(packaged, "package.json"), JSON.stringify({ type: "module", name: "isolated-gateway-fixture" }));
    for (const file of ["headless.mjs", "sqlite-worker.mjs", "THIRD_PARTY_NOTICES.txt"]) cpSync(join(artifacts, file), join(dist, file));
    const installedNative = join(packaged, "node_modules", manifest.name);
    mkdirSync(dirname(installedNative), { recursive: true });
    cpSync(nativeRoot, installedNative, { recursive: true, dereference: true });
    assert.deepEqual(readdirSync(join(packaged, "node_modules/@libsql")), [manifest.name.split("/")[1]]);
    assert.equal(existsSync(join(packaged, "src")), false); assert.equal(existsSync(join(packaged, "scripts/sqlite-worker.mjs")), false);
    writeFileSync(join(root, "guard.mjs"), guard); writeFileSync(join(root, "loader.mjs"), loader); writeFileSync(join(root, "probe.mjs"), probe);
    const positive = await launch(root, "main");
    assert.equal(positive.code, 0, positive.stderr || positive.stdout);
    assert.match(positive.stdout, /BOUNDARY_RESULT .*"http":true.*"sql":true.*"reopened":true.*"gracefulShutdown":true/);
    assert.equal(existsSync(join(root, "violations.log")), false);
    rmSync(join(dist, "sqlite-worker.mjs"));
    const missing = await launch(root, "missing-worker");
    assert.equal(missing.code, 0, missing.stderr || missing.stdout);
    assert.match(missing.stdout, /BOUNDARY_RESULT .*"missingWorkerRefused":true/);
    assert.equal(existsSync(join(root, "violations.log")), false);
  } finally { rmSync(root, { recursive: true, force: true }); }
});

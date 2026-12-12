import test from "node:test";
import assert from "node:assert/strict";
import { copyFile, lstat, mkdir, mkdtemp, open, readFile, readdir, rm, unlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { writePrivateFileExclusive } from "../lib/private-file.mjs";

async function fixture(t) {
  const directory = await mkdtemp(join(tmpdir(), "nexus-private-file-"));
  t.after(() => rm(directory, { recursive: true, force: true }));
  return directory;
}

test("the legacy create-only policy preserves a destination and its contents on EEXIST", async t => {
  const directory = await fixture(t), path = join(directory, "manifest.json");
  await writePrivateFileExclusive(path, "original");
  await assert.rejects(writePrivateFileExclusive(path, "replacement"), { code: "EEXIST" });
  assert.equal(await readFile(path, "utf8"), "original");
  assert.deepEqual(await readdir(directory), ["manifest.json"]);
  if (process.platform !== "win32") assert.equal((await lstat(path)).mode & 0o777, 0o600);
});

test("a caller may preserve its legacy no-fsync policy", async t => {
  const directory = await fixture(t), probePath = join(directory, "probe");
  const probe = await open(probePath, "wx", 0o600);
  const prototype = Object.getPrototypeOf(probe);
  await probe.close(); await unlink(probePath);
  const sync = t.mock.method(prototype, "sync", async () => { throw new Error("sync must not be acquired implicitly"); });
  await writePrivateFileExclusive(join(directory, "key.pem"), "key", { syncFile: false });
  assert.equal(sync.mock.callCount(), 0);
  assert.equal(await readFile(join(directory, "key.pem"), "utf8"), "key");
});

test("atomic publication admits one complete concurrent winner and preserves all losing attempts", async t => {
  const directory = await fixture(t), path = join(directory, "config.json");
  const attempts = Array.from({ length: 16 }, (_, index) => JSON.stringify({ owner: index, value: "x".repeat(4096) }));
  const results = await Promise.allSettled(attempts.map(content =>
    writePrivateFileExclusive(path, content, { atomic: true })));
  const winners = results.flatMap((result, index) => result.status === "fulfilled" ? [index] : []);
  assert.equal(winners.length, 1);
  for (const result of results) if (result.status === "rejected") assert.equal(result.reason.code, "EEXIST");
  assert.equal(await readFile(path, "utf8"), attempts[winners[0]]);
  assert.deepEqual(await readdir(directory), ["config.json"]);
});

test("atomic publication never replaces an existing file or directory", async t => {
  const directory = await fixture(t), file = join(directory, "existing"), folder = join(directory, "folder");
  await writeFile(file, "winner", { mode: 0o600 }); await mkdir(folder);
  for (const path of [file, folder]) {
    await assert.rejects(writePrivateFileExclusive(path, "replacement", { atomic: true }), { code: "EEXIST" });
  }
  assert.equal(await readFile(file, "utf8"), "winner");
  assert.equal((await lstat(folder)).isDirectory(), true);
  assert.deepEqual((await readdir(directory)).sort(), ["existing", "folder"]);
});

test("an atomic content-write failure removes only its unpublished temporary", async t => {
  const directory = await fixture(t), path = join(directory, "config.json");
  await assert.rejects(writePrivateFileExclusive(path, null, { atomic: true }), TypeError);
  assert.deepEqual(await readdir(directory), []);
});

test("strict durability syncs the file and containing directory only when requested", async t => {
  if (process.platform === "win32") {
    await assert.rejects(writePrivateFileExclusive(join(await fixture(t), "config"), "value", {
      atomic: true, syncDirectory: true,
    }), { code: "ENOTSUP" });
    return;
  }
  const directory = await fixture(t), probePath = join(directory, "probe");
  const probe = await open(probePath, "wx", 0o600), prototype = Object.getPrototypeOf(probe);
  const originalSync = prototype.sync;
  await probe.close(); await unlink(probePath);
  const kinds = [];
  t.mock.method(prototype, "sync", async function () {
    kinds.push((await this.stat()).isDirectory() ? "directory" : "file");
    return originalSync.call(this);
  });
  await writePrivateFileExclusive(join(directory, "config.json"), "complete", { atomic: true, syncDirectory: true });
  assert.deepEqual(kinds, ["file", "directory"]);
  assert.deepEqual(await readdir(directory), ["config.json"]);
});

test("a directory-sync failure reports an error without deleting an already published destination", async t => {
  if (process.platform === "win32") return;
  const directory = await fixture(t), path = join(directory, "config.json"), probePath = join(directory, "probe");
  const probe = await open(probePath, "wx", 0o600), prototype = Object.getPrototypeOf(probe);
  const originalSync = prototype.sync;
  await probe.close(); await unlink(probePath);
  t.mock.method(prototype, "sync", async function () {
    if ((await this.stat()).isDirectory()) throw Object.assign(new Error("fixture directory sync failure"), { code: "EIO" });
    return originalSync.call(this);
  });
  await assert.rejects(writePrivateFileExclusive(path, "complete", { atomic: true, syncDirectory: true }), { code: "EIO" });
  assert.equal(await readFile(path, "utf8"), "complete");
  assert.deepEqual(await readdir(directory), ["config.json"]);
});

test("unsupported strict directory sync refuses before any publication", async t => {
  const directory = await fixture(t), descriptor = Object.getOwnPropertyDescriptor(process, "platform");
  try {
    Object.defineProperty(process, "platform", { value: "win32" });
    await assert.rejects(writePrivateFileExclusive(join(directory, "config.json"), "value", {
      atomic: true, syncDirectory: true,
    }), { code: "ENOTSUP" });
  } finally { Object.defineProperty(process, "platform", descriptor); }
  assert.deepEqual(await readdir(directory), []);
});

test("a separate package imports the single allowlisted implementation without launching Nexus", async t => {
  const directory = await fixture(t), root = fileURLToPath(new URL("..", import.meta.url));
  const manifest = JSON.parse(await readFile(join(root, "package.json"), "utf8"));
  const installed = join(directory, "node_modules", "@egregore", "nexus");
  for (const relative of ["package.json", "lib/private-file.mjs", "lib/private-file.d.mts"]) {
    if (relative !== "package.json") assert.equal(manifest.files.includes(relative), true);
    const destination = join(installed, relative);
    await mkdir(dirname(destination), { recursive: true });
    await copyFile(join(root, relative), destination);
  }
  const output = join(directory, "config.json"), consumer = join(directory, "consumer.mjs");
  await writeFile(consumer, `import { writePrivateFileExclusive } from '@egregore/nexus/lib/private-file.mjs';
await writePrivateFileExclusive(${JSON.stringify(output)}, new Uint8Array([0, 1, 255]), { atomic: true });\n`);
  const result = spawnSync(process.execPath, [consumer], { cwd: directory, encoding: "utf8", timeout: 3000 });
  assert.equal(result.error, undefined);
  assert.equal(result.status, 0, result.stderr);
  assert.equal(result.signal, null);
  assert.equal(result.stdout, ""); assert.equal(result.stderr, "");
  assert.deepEqual(await readFile(output), Buffer.from([0, 1, 255]));
});

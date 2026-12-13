// Real npm selection against a loopback-only registry; no published package or external registry.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import {
  chmodSync, copyFileSync, cpSync, existsSync, mkdirSync, mkdtempSync,
  readFileSync, readdirSync, realpathSync, rmSync, writeFileSync,
} from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { delimiter, dirname, join, resolve } from "node:path";
import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";
import test from "node:test";
import { platformTarget } from "../lib/platform-target.mjs";
import { acpFixture } from "./acp-fixture.mjs";

const source = fileURLToPath(new URL("..", import.meta.url));
const repository = resolve(source, "../..");
const hostTarget = platformTarget({ platform: process.platform, arch: process.arch,
  glibcVersionRuntime: process.platform === "linux" ? process.report.getReport().header.glibcVersionRuntime : undefined });
const targets = ["linux-x64-gnu", "linux-arm64-gnu", "darwin-x64", "darwin-arm64", "win32-x64-msvc"];
const sha = (algorithm, bytes, encoding = "hex") => createHash(algorithm).update(bytes).digest(encoding);

function npmCli() {
  const candidates = [
    process.env.npm_execpath,
    join(dirname(process.execPath), "node_modules/npm/bin/npm-cli.js"),
    join(dirname(process.execPath), "../lib/node_modules/npm/bin/npm-cli.js"),
    ...(process.env.PATH ?? "").split(delimiter).flatMap(directory => [
      join(directory, "npm"), join(directory, "node_modules/npm/bin/npm-cli.js"),
    ]),
  ];
  for (const candidate of candidates.filter(Boolean)) {
    try {
      const path = realpathSync(candidate);
      if (/[/\\]npm-cli\.js$/.test(path)) return path;
    } catch { /* Try the next locally installed npm entry. */ }
  }
  throw new Error("fixture requires the locally installed npm CLI");
}

function environment(root, registry) {
  const home = join(root, "home");
  const cache = join(root, "cache");
  mkdirSync(home, { recursive: true }); mkdirSync(cache, { recursive: true });
  const userConfig = join(root, "user.npmrc"), globalConfig = join(root, "global.npmrc");
  writeFileSync(userConfig, ""); writeFileSync(globalConfig, "");
  return {
    PATH: `${dirname(process.execPath)}${delimiter}${process.env.PATH ?? ""}`,
    HOME: home, USERPROFILE: home, APPDATA: join(home, "AppData/Roaming"), LOCALAPPDATA: join(home, "AppData/Local"),
    ...(process.env.SystemRoot ? { SystemRoot: process.env.SystemRoot } : {}),
    ...(process.env.ComSpec ? { ComSpec: process.env.ComSpec } : {}),
    npm_config_cache: cache, npm_config_registry: registry, npm_config_userconfig: userConfig, npm_config_globalconfig: globalConfig,
    npm_config_audit: "false", npm_config_fund: "false", npm_config_update_notifier: "false",
    npm_config_fetch_retries: "0", npm_config_fetch_timeout: "10000", npm_config_proxy: "", npm_config_https_proxy: "",
    HTTP_PROXY: "", HTTPS_PROXY: "", ALL_PROXY: "", NO_PROXY: "127.0.0.1,localhost", NEXUS_NO_SETUP: "1",
  };
}

// Async spawn keeps the registry event loop serving npm. Both time and captured output are bounded.
function run(program, args, { cwd, env }) {
  return new Promise((resolveRun, reject) => {
    const child = spawn(program, args, { cwd, env, windowsHide: true,
      detached: process.platform !== "win32", stdio: ["ignore", "pipe", "pipe"] });
    let stdout = "", stderr = "", bytes = 0, failure, stopping = false;
    const stop = message => {
      failure ??= new Error(message);
      if (stopping) return;
      stopping = true;
      if (process.platform !== "win32" && child.pid) {
        try { process.kill(-child.pid, "SIGKILL"); } catch { child.kill("SIGKILL"); }
      } else if (child.pid && process.env.SystemRoot) {
        const killer = spawn(join(process.env.SystemRoot, "System32/taskkill.exe"),
          ["/PID", String(child.pid), "/T", "/F"], { windowsHide: true, stdio: "ignore" });
        const cleanup = setTimeout(() => { killer.kill(); child.kill("SIGKILL"); }, 2000);
        killer.once("error", () => { clearTimeout(cleanup); child.kill("SIGKILL"); });
        killer.once("close", () => { clearTimeout(cleanup); child.kill("SIGKILL"); });
      } else child.kill("SIGKILL");
    };
    const timer = setTimeout(() => stop("fixture child exceeded 25s"), 25_000);
    child.stdout.on("data", chunk => { bytes += chunk.length; if (bytes > 512 * 1024) stop("fixture output exceeded budget"); else stdout += chunk; });
    child.stderr.on("data", chunk => { bytes += chunk.length; if (bytes > 512 * 1024) stop("fixture output exceeded budget"); else stderr += chunk; });
    child.once("error", error => { failure = error; });
    child.once("close", code => {
      clearTimeout(timer);
      if (failure) reject(failure); else resolveRun({ code, stdout, stderr });
    });
  });
}

async function pack(cli, directory, packs, env) {
  const result = await run(process.execPath, [cli, "pack", "--ignore-scripts", "--offline", "--json", "--pack-destination", packs], { cwd: directory, env });
  assert.equal(result.code, 0, result.stderr || result.stdout);
  const report = JSON.parse(result.stdout)[0];
  const bytes = readFileSync(join(packs, report.filename));
  assert.ok(bytes.length < 8 * 1024 * 1024, "fixture platform tarballs must remain small");
  return bytes;
}

test("real npm installs only the host package from all five exact optional pins", { skip: !hostTarget, timeout: 90_000 }, async () => {
  const root = realpathSync(mkdtempSync(join(tmpdir(), "nexus-platform-install-")));
  const requests = [];
  const packages = new Map();
  const server = createServer((request, response) => {
    const pathname = new URL(request.url, "http://127.0.0.1").pathname;
    let name;
    try { name = decodeURIComponent(pathname.slice(1)); } catch { response.writeHead(400); response.end(); return; }
    requests.push({ name, method: request.method });
    if (request.method !== "GET") { response.writeHead(405); response.end(); return; }
    const tarball = pathname.startsWith("/tarballs/");
    const entry = tarball ? [...packages.values()].find(value => value.tarPath === pathname) : packages.get(name);
    if (!entry) { response.writeHead(404); response.end(); return; }
    if (tarball) {
      response.writeHead(200, { "content-type": "application/octet-stream", "content-length": entry.bytes.length });
      response.end(entry.bytes);
    } else {
      const address = server.address();
      const origin = `http://127.0.0.1:${address.port}`;
      response.writeHead(200, { "content-type": "application/json" });
      response.end(JSON.stringify({ name: entry.manifest.name, "dist-tags": { latest: entry.manifest.version },
        versions: { [entry.manifest.version]: { ...entry.manifest, dist: {
          tarball: origin + entry.tarPath, shasum: sha("sha1", entry.bytes), integrity: `sha512-${sha("sha512", entry.bytes, "base64")}`,
        } } } }));
    }
  });
  try {
    const cli = npmCli();
    const packs = join(root, "packs"); mkdirSync(packs);
    const packEnv = environment(join(root, "pack-env"), "http://127.0.0.1:9");
    const facadeDirectory = join(root, "facade"); mkdirSync(facadeDirectory);
    for (const path of ["bin", "lib", "scripts", "package.json", "LICENSE"]) {
      cpSync(join(source, path), join(facadeDirectory, path), { recursive: true });
    }
    const facade = JSON.parse(readFileSync(join(facadeDirectory, "package.json")));
    const pins = Object.fromEntries(targets.map(target => [`@egregore/nexus-cli-${target}`, facade.version]));
    assert.deepEqual(facade.optionalDependencies, pins); // The staged facade keeps ALL five real exact pins unchanged.
    const add = async (manifest, directory) => {
      const bytes = await pack(cli, directory, packs, packEnv);
      packages.set(manifest.name, { manifest, bytes, tarPath: `/tarballs/${manifest.name.split("/")[1]}-${manifest.version}.tgz` });
    };
    await add(facade, facadeDirectory);
    for (const target of targets) {
      const name = `@egregore/nexus-cli-${target}`;
      const directory = join(root, `platform-${target}`); mkdirSync(join(directory, "bin"), { recursive: true });
      const manifest = JSON.parse(readFileSync(join(repository, "packages", name.split("/")[1], "package.json")));
      assert.equal(manifest.name, name); assert.equal(manifest.version, facade.version);
      writeFileSync(join(directory, "package.json"), JSON.stringify(manifest));
      const binary = join(directory, "bin", target.startsWith("win32") ? "nexus.exe" : "nexus");
      if (target === hostTarget && process.platform === "win32") {
        // A real small Windows PE avoids pretending that a text script is an executable .exe.
        const command = process.env.ComSpec ?? join(process.env.SystemRoot, "System32/cmd.exe");
        copyFileSync(command, binary);
      } else {
        writeFileSync(binary, target === hostTarget ? "#!/bin/sh\nprintf 'selected-host\\n'\n" : `foreign-payload:${target}\n`);
      }
      chmodSync(binary, 0o755);
      writeFileSync(join(directory, "integrity.json"), JSON.stringify({ version: manifest.version, target,
        sha256: sha("sha256", readFileSync(binary)), acpSha256: acpFixture(join(directory, "acp")) }));
      await add(manifest, directory);
    }
    await new Promise((ready, reject) => { server.once("error", reject); server.listen(0, "127.0.0.1", ready); });
    const registry = `http://127.0.0.1:${server.address().port}`;
    for (const ignoreScripts of [true, false]) {
      const install = join(root, ignoreScripts ? "ignore-scripts" : "normal"); mkdirSync(install);
      writeFileSync(join(install, "package.json"), '{"private":true}');
      const env = environment(join(install, "environment"), registry);
      const installedFacade = join(install, "node_modules/@egregore/nexus-cli");
      const capturedCompatibility = join(installedFacade, "native", hostTarget, process.platform === "win32" ? "nexus.exe" : "nexus");
      assert.equal(existsSync(capturedCompatibility), false);
      const firstRequest = requests.length;
      const result = await run(process.execPath, [cli, "install", `@egregore/nexus-cli@${facade.version}`,
        `--ignore-scripts=${ignoreScripts}`, "--no-audit", "--no-fund", "--no-package-lock", "--include=optional"], { cwd: install, env });
      assert.equal(result.code, 0, result.stderr || result.stdout);
      assert.deepEqual(JSON.parse(readFileSync(join(installedFacade, "package.json"))).optionalDependencies, pins);
      const fetched = requests.slice(firstRequest);
      const platformTarballs = fetched.filter(request => request.name.startsWith("tarballs/nexus-cli-") && request.name !== `tarballs/nexus-cli-${facade.version}.tgz`);
      assert.deepEqual(platformTarballs.map(request => request.name), [`tarballs/nexus-cli-${hostTarget}-${facade.version}.tgz`]);
      for (const target of targets) {
        const name = `@egregore/nexus-cli-${target}`;
        assert.ok(fetched.some(request => request.name === name), `npm must resolve metadata for ${name}`);
        assert.equal(existsSync(join(install, "node_modules", name)), target === hostTarget);
      }
      if (ignoreScripts) assert.equal(existsSync(join(installedFacade, "native")), false);
      else {
        assert.deepEqual(readdirSync(join(installedFacade, "native")), [hostTarget]);
        assert.ok(existsSync(capturedCompatibility));
        acpFixture(join(dirname(capturedCompatibility), "acp"), "original", true);
      }
      const args = process.platform === "win32" ? ["/d", "/c", "echo selected-host"] : ["--version"];
      const launched = await run(process.execPath, [join(installedFacade, "bin/nexus.mjs"), ...args], { cwd: install, env });
      assert.equal(launched.code, 0, launched.stderr);
      assert.equal(launched.stdout.trim(), "selected-host");
      if (!ignoreScripts) {
        const oldUpdaterVerification = await run(capturedCompatibility, args, { cwd: install, env });
        assert.equal(oldUpdaterVerification.code, 0, oldUpdaterVerification.stderr);
        assert.equal(oldUpdaterVerification.stdout.trim(), "selected-host");
      }
    }
    assert.ok(requests.every(request => packages.has(request.name) || request.name.startsWith("tarballs/")));
  } finally {
    server.closeAllConnections?.();
    await new Promise(resolveClose => server.close(resolveClose));
    rmSync(root, { recursive: true, force: true });
  }
});

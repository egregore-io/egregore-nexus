// Serve the exact candidate packages to a single isolated updater smoke.
import { execFileSync, spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { createReadStream, createWriteStream, existsSync, readFileSync, statSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import { basename, join, resolve } from "node:path";
import { pipeline } from "node:stream/promises";
import { fileURLToPath } from "node:url";
import { releasePackageNames, tarballName } from "./nexus-npm-release-layout.mjs";

const rollbackHashes = {
  "@egregore/nexus-cli": "2ec914e9c8d0731e535179497283453004104bd2bc781bea2e6fe6f74f3a46b8",
  "@egregore/nexus-gateway": "f69e4bd41764945e822f450aef595633398a84925132250a5b3683e765861b25",
  "@egregore/nexus": "099b287eb93e0c7a2d9f405592dd6682c6d5bb3bdd9fb8bb26a874d0a34ca21d",
};

export async function fetchPublishedRollbackArchives(directory) {
  const version = "0.2.3";
  return Promise.all(releasePackageNames(version).map(async name => {
    const response = await fetch(`https://registry.npmjs.org/${encodeURIComponent(name)}/${version}`, {
      redirect: "error", signal: AbortSignal.timeout(30_000),
    });
    if (!response.ok) throw new Error(`Cannot read published ${name}@${version}: HTTP ${response.status}`);
    const { name: actualName, version: actualVersion, dist } = await response.json();
    const url = new URL(dist?.tarball);
    const basenameExpected = `${name.split("/")[1]}-${version}.tgz`;
    if (actualName !== name || actualVersion !== version || url.origin !== "https://registry.npmjs.org"
        || url.username || url.password || url.search || url.hash || url.pathname !== `/${name}/-/${basenameExpected}`
        || !/^sha512-[A-Za-z0-9+/]+={0,2}$/.test(dist.integrity)) {
      throw new Error(`Unexpected published metadata for ${name}@${version}`);
    }
    const tarball = await fetch(url, { redirect: "error", signal: AbortSignal.timeout(120_000) });
    if (!tarball.ok || !tarball.body) throw new Error(`Cannot download ${name}@${version}: HTTP ${tarball.status}`);
    const archive = join(directory, tarballName(name, version));
    await pipeline(tarball.body, createWriteStream(archive, { flags: "wx", mode: 0o600 }));
    const sha256 = createHash("sha256"), sha512 = createHash("sha512");
    for await (const chunk of createReadStream(archive)) { sha256.update(chunk); sha512.update(chunk); }
    if (sha256.digest("hex") !== rollbackHashes[name] || `sha512-${sha512.digest("base64")}` !== dist.integrity) {
      throw new Error(`Published tarball integrity mismatch for ${name}@${version}`);
    }
    return archive;
  }));
}

export function startFixtureRegistry(readyFile, archives, env, rollbackArchives = []) {
  const args = [fileURLToPath(import.meta.url), readyFile, ...archives];
  if (rollbackArchives.length) args.push("--rollback", ...rollbackArchives);
  const child = spawn(process.execPath, args, { env, stdio: "inherit" });
  try {
    const deadline = Date.now() + 20_000;
    const sleep = new Int32Array(new SharedArrayBuffer(4));
    while (!existsSync(readyFile)) {
      if (Date.now() >= deadline) throw new Error("Fixture registry failed to start");
      Atomics.wait(sleep, 0, 0, 25);
    }
    const port = readFileSync(readyFile, "utf8");
    if (!/^\d{1,5}$/.test(port)) throw new Error("Invalid fixture registry port");
    return { url: `http://127.0.0.1:${port}`, stop: () => child.kill() };
  } catch (error) {
    child.kill();
    throw error;
  }
}

function serve(readyFile, args) {
  const split = args.indexOf("--rollback");
  const candidates = split < 0 ? args : args.slice(0, split);
  const rollbacks = split < 0 ? [] : args.slice(split + 1);
  if (!readyFile || ![3, 8].includes(candidates.length) || (split >= 0 && rollbacks.length !== 3)) {
    throw new Error("Expected a readiness file and complete candidate and optional rollback tarball sets");
  }
  const packages = new Map();
  const downloads = new Map();
  function addRelease(archives, candidate, requiredVersion) {
    let version = requiredVersion;
    const names = new Set();
    for (const path of archives) {
      const manifest = JSON.parse(execFileSync("tar", ["-xOzf", path, "package/package.json"], { encoding: "utf8" }));
      version ??= manifest.version;
      const name = manifest.name;
      if (!releasePackageNames(version).includes(name) || manifest.version !== version || names.has(name) ||
          basename(path) !== tarballName(name, version)) throw new Error("Unexpected or duplicate fixture package");
      names.add(name);
      const integrity = "sha512-" + createHash("sha512").update(readFileSync(path)).digest("base64");
      const download = "/fixture-tarballs/" + basename(path);
      const item = packages.get("/" + name) ?? { name, latest: version, versions: new Map() };
      if (item.versions.has(version) || downloads.has(download) || (!candidate && !packages.has("/" + name))) {
        throw new Error("Unexpected duplicate or rollback-only package");
      }
      item.versions.set(version, { manifest, download, integrity });
      packages.set("/" + name, item);
      downloads.set(download, path);
    }
    if (names.size !== releasePackageNames(version).length) throw new Error("Incomplete fixture tarball set");
  }
  addRelease(candidates, true);
  if (rollbacks.length) addRelease(rollbacks, false, "0.2.3");

  const server = createServer((request, response) => {
    if (request.method !== "GET" || !request.url?.startsWith("/")) {
      response.writeHead(405).end();
      return;
    }
    const rawPath = request.url.split("?")[0];
    let path;
    try { path = decodeURIComponent(rawPath); }
    catch { response.writeHead(400).end(); return; }
    const item = packages.get(path);
    if (item) {
      const metadata = {
        name: item.name,
        "dist-tags": { latest: item.latest },
        versions: Object.fromEntries([...item.versions].map(([version, { manifest, download, integrity }]) => [
          version, { ...manifest, dist: { tarball: `http://127.0.0.1:${server.address().port}${download}`, integrity } },
        ])),
      };
      response.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify(metadata));
      return;
    }
    const archive = downloads.get(path);
    if (archive) {
      if (rollbacks.length) console.log(`[upgrade-registry] served ${basename(archive)}`);
      response.writeHead(200, { "Content-Type": "application/octet-stream", "Content-Length": statSync(archive).size });
      createReadStream(archive).pipe(response);
      return;
    }
    response.writeHead(302, { Location: "https://registry.npmjs.org" + request.url }).end();
  });
  server.listen(0, "127.0.0.1", () => writeFileSync(readyFile, String(server.address().port), { flag: "wx" }));
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  serve(process.argv[2], process.argv.slice(3));
}

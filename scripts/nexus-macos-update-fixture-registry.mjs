// Serve the exact candidate packages to a single isolated updater smoke.
import { execFileSync, spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { createReadStream, existsSync, readFileSync, statSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import { basename, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { releasePackageNames, tarballName } from "./nexus-npm-release-layout.mjs";

export function startFixtureRegistry(readyFile, archives, env) {
  const child = spawn(process.execPath, [fileURLToPath(import.meta.url), readyFile, ...archives], { env, stdio: "inherit" });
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

function serve(readyFile, archives) {
  if (!readyFile || ![3, 8].includes(archives.length)) throw new Error("Expected a readiness file and the complete candidate tarball set");
  const packages = new Map();
  const downloads = new Map();
  let version;
  for (const path of archives) {
    const manifest = JSON.parse(execFileSync("tar", ["-xOzf", path, "package/package.json"], { encoding: "utf8" }));
    version ??= manifest.version;
    if (!releasePackageNames(version).includes(manifest.name) || manifest.version !== version ||
        packages.has("/" + manifest.name) || basename(path) !== tarballName(manifest.name, version)) {
      throw new Error("Unexpected or duplicate fixture package");
    }
    const integrity = "sha512-" + createHash("sha512").update(readFileSync(path)).digest("base64");
    const download = "/fixture-tarballs/" + basename(path);
    packages.set("/" + manifest.name, { manifest, download, integrity });
    downloads.set(download, path);
  }
  if (packages.size !== releasePackageNames(version).length) throw new Error("Incomplete candidate tarballs");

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
      const { manifest, download, integrity } = item;
      const dist = { tarball: `http://127.0.0.1:${server.address().port}${download}`, integrity };
      const metadata = {
        name: manifest.name,
        "dist-tags": { latest: manifest.version },
        versions: { [manifest.version]: { ...manifest, dist } },
      };
      response.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify(metadata));
      return;
    }
    const archive = downloads.get(path);
    if (archive) {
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

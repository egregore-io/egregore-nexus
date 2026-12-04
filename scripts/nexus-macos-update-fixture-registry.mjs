// Serve the exact candidate packages to a single isolated updater smoke.
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { createReadStream, readFileSync, statSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import { basename } from "node:path";

const [readyFile, ...archives] = process.argv.slice(2);
if (!readyFile || archives.length !== 3) throw new Error("Expected a readiness file and three candidate tarballs");
const names = new Set(["@egregore/nexus", "@egregore/nexus-cli", "@egregore/nexus-gateway"]);
const packages = new Map();
const downloads = new Map();
for (const path of archives) {
  const manifest = JSON.parse(execFileSync("tar", ["-xOzf", path, "package/package.json"], { encoding: "utf8" }));
  if (!names.delete(manifest.name)) throw new Error("Unexpected or duplicate fixture package");
  const integrity = "sha512-" + createHash("sha512").update(readFileSync(path)).digest("base64");
  const download = "/fixture-tarballs/" + basename(path);
  packages.set("/" + manifest.name, { manifest, download, integrity });
  downloads.set(download, path);
}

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

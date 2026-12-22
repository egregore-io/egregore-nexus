#!/usr/bin/env node
/**
 * Minimal loopback-only static file server for serving a built Lens `dist/`
 * bundle to the sandbox Electron shell (SPA fallback to `index.html`).
 */
import fs from "node:fs";
import http from "node:http";
import path from "node:path";
import process from "node:process";

const MIME = {
  ".html": "text/html; charset=utf-8",
  ".js": "application/javascript; charset=utf-8",
  ".mjs": "application/javascript; charset=utf-8",
  ".cjs": "application/javascript; charset=utf-8",
  ".css": "text/css; charset=utf-8",
  ".json": "application/json; charset=utf-8",
  ".svg": "image/svg+xml",
  ".png": "image/png",
  ".jpg": "image/jpeg",
  ".jpeg": "image/jpeg",
  ".webp": "image/webp",
  ".ico": "image/x-icon",
  ".woff": "font/woff",
  ".woff2": "font/woff2",
  ".ttf": "font/ttf",
  ".wasm": "application/wasm",
  ".map": "application/json; charset=utf-8",
};

const distDir = path.resolve(process.argv[2] || "");
const port = Number(process.argv[3] || 0);
const host = "127.0.0.1";

if (!distDir || !fs.existsSync(path.join(distDir, "index.html"))) {
  process.stderr.write(`nexus-sandbox-static-server: missing index.html in ${distDir}\n`);
  process.exit(2);
}
if (!Number.isInteger(port) || port <= 0 || port > 65535) {
  process.stderr.write(`nexus-sandbox-static-server: invalid port ${process.argv[3]}\n`);
  process.exit(2);
}

const realDist = fs.realpathSync(distDir);

function resolveSafe(urlPath) {
  let decoded;
  try {
    decoded = decodeURIComponent(urlPath.split("?")[0] || "/");
  } catch {
    return null;
  }
  const rel = decoded.replace(/^\/+/, "");
  const candidate = path.resolve(realDist, rel || "index.html");
  if (candidate !== realDist && !candidate.startsWith(realDist + path.sep)) {
    return null;
  }
  try {
    const st = fs.statSync(candidate);
    if (st.isFile()) return candidate;
  } catch {
    // Fall through to SPA index.html for client-side routes without extensions.
  }
  if (!path.extname(rel)) {
    return path.join(realDist, "index.html");
  }
  return null;
}

const server = http.createServer((req, res) => {
  const method = (req.method || "GET").toUpperCase();
  if (method !== "GET" && method !== "HEAD") {
    res.writeHead(405);
    res.end();
    return;
  }
  if ((req.url || "").split("?")[0] === "/__sandbox_health") {
    res.writeHead(200, { "content-type": "application/json; charset=utf-8" });
    res.end(JSON.stringify({ ok: true, dist: realDist, port }));
    return;
  }
  const filePath = resolveSafe(req.url || "/");
  if (!filePath) {
    res.writeHead(404);
    res.end("Not Found");
    return;
  }
  const ext = path.extname(filePath).toLowerCase();
  res.writeHead(200, {
    "content-type": MIME[ext] || "application/octet-stream",
    "cache-control": filePath.endsWith("index.html") ? "no-cache" : "public, max-age=300",
  });
  if (method === "HEAD") {
    res.end();
    return;
  }
  fs.createReadStream(filePath).pipe(res);
});

for (const sig of ["SIGTERM", "SIGINT"]) {
  process.on(sig, () => {
    server.close(() => process.exit(0));
    setTimeout(() => process.exit(0), 2000).unref();
  });
}

server.listen(port, host, () => {
  process.stdout.write(`sandbox lens renderer listening on http://${host}:${port} (${realDist})\n`);
});

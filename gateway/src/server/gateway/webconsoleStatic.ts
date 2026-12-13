import { existsSync } from "node:fs";
import { readFile, realpath, stat } from "node:fs/promises";
import { dirname, extname, isAbsolute, join, relative, resolve, sep } from "node:path";
import { fileURLToPath } from "node:url";
import {
  ANDROID_ASSET_LINKS_PATH,
  resolveConfiguredAndroidAppLinks,
  serveAndroidAssetLinks,
  type AndroidAppLinkEntry,
} from "../devices/androidAssetLinks";

export interface WebconsoleStaticOptions {
  distDir?: string;
  env?: NodeJS.ProcessEnv;
  nexusHome?: string;
  androidAppLinks?: readonly AndroidAppLinkEntry[];
}

const HERE = dirname(fileURLToPath(import.meta.url));

export function resolveWebconsoleDistDir(
  options: WebconsoleStaticOptions = {},
  env: NodeJS.ProcessEnv = process.env,
): string | null {
  const candidates = [
    options.distDir?.trim(),
    env.NEXUS_WEBCONSOLE_DIST_DIR?.trim(),
    resolve(HERE, "../webconsole/dist"),
    resolve(HERE, "../../webconsole/dist"),
    resolve(HERE, "../../../webconsole/dist"),
  ].filter((value): value is string => Boolean(value));

  for (const dir of candidates) {
    if (existsSync(join(dir, "index.html"))) {
      return resolve(dir);
    }
  }
  for (const dir of candidates) {
    if (existsSync(dir)) {
      return resolve(dir);
    }
  }
  return null;
}

function hasUnsafePathToken(pathname: string): boolean {
  if (pathname.includes("\0") || pathname.includes("\\")) return true;
  const segments = pathname.split("/");
  return segments.some((seg) => {
    if (seg === "..") return true;
    try {
      const decoded = decodeURIComponent(seg);
      return (
        decoded === ".." ||
        decoded.includes("\0") ||
        decoded.includes("\\") ||
        decoded.split("/").some((s) => s === "..")
      );
    } catch {
      return true;
    }
  });
}

function contentTypeForPath(filePath: string): string {
  switch (extname(filePath).toLowerCase()) {
    case ".css":
      return "text/css; charset=utf-8";
    case ".html":
      return "text/html; charset=utf-8";
    case ".js":
    case ".mjs":
      return "text/javascript; charset=utf-8";
    case ".json":
      return "application/json; charset=utf-8";
    case ".svg":
      return "image/svg+xml";
    case ".png":
      return "image/png";
    case ".ico":
      return "image/x-icon";
    case ".woff2":
      return "font/woff2";
    case ".woff":
      return "font/woff";
    case ".wasm":
      return "application/wasm";
    default:
      return "application/octet-stream";
  }
}

function jsonError(status: number, code: string, message: string): Response {
  return new Response(JSON.stringify({ error: { code, message } }), {
    status,
    headers: { "content-type": "application/json" },
  });
}

async function serveFileIfSafe(
  rootReal: string,
  filePath: string,
  method: string,
  isImmutableAsset: boolean,
): Promise<Response | null> {
  let fileStat;
  try {
    fileStat = await stat(filePath);
  } catch {
    return null;
  }
  if (!fileStat.isFile()) return null;

  let fileReal: string;
  try {
    fileReal = await realpath(filePath);
  } catch {
    return null;
  }
  const rel = relative(rootReal, fileReal);
  if (rel.startsWith("..") || isAbsolute(rel)) {
    return jsonError(403, "forbidden", "path traversal refused");
  }

  const headers = new Headers({
    "content-type": contentTypeForPath(fileReal),
    "content-length": String(fileStat.size),
    "cache-control": isImmutableAsset
      ? "public, max-age=31536000, immutable"
      : extname(fileReal).toLowerCase() === ".html"
        ? "no-cache"
        : "public, max-age=300",
  });

  if (method === "HEAD") {
    return new Response(null, { status: 200, headers });
  }
  const body = await readFile(fileReal);
  return new Response(new Uint8Array(body), { status: 200, headers });
}

/**
 * Serves built `webconsole/dist` static assets and SPA `index.html` fallback
 * for non-`/api/*` GET/HEAD requests with zero Vite runtime dependency.
 */
export async function serveWebconsoleStatic(
  request: Request,
  options: WebconsoleStaticOptions = {},
): Promise<Response> {
  const method = request.method.toUpperCase();
  if (method !== "GET" && method !== "HEAD") {
    return jsonError(405, "method_not_allowed", "method not allowed");
  }

  const url = new URL(request.url);
  if (hasUnsafePathToken(url.pathname)) {
    return jsonError(403, "forbidden", "path traversal refused");
  }

  let decodedPath: string;
  try {
    decodedPath = decodeURIComponent(url.pathname);
  } catch {
    return jsonError(400, "bad_request", "invalid URL encoding");
  }
  if (hasUnsafePathToken(decodedPath)) {
    return jsonError(403, "forbidden", "path traversal refused");
  }

  if (decodedPath === ANDROID_ASSET_LINKS_PATH) {
    const entries = resolveConfiguredAndroidAppLinks({
      env: options.env ?? process.env,
      nexusHome: options.nexusHome,
      explicitEntries: options.androidAppLinks,
    });
    const dalResponse = serveAndroidAssetLinks(method, entries);
    if (dalResponse) return dalResponse;
  }

  const distDir = resolveWebconsoleDistDir(options);
  if (!distDir) {
    return jsonError(404, "not_found", "bundled webconsole assets are not built");
  }

  let rootReal: string;
  try {
    rootReal = await realpath(distDir);
  } catch {
    return jsonError(404, "not_found", "bundled webconsole assets unavailable");
  }

  const trimmed = decodedPath.replace(/^\/+/, "");
  if (trimmed) {
    const candidate = resolve(distDir, trimmed);
    const rel = relative(distDir, candidate);
    if (rel.startsWith("..") || isAbsolute(rel) || rel.split(sep).includes("..")) {
      return jsonError(403, "forbidden", "path traversal refused");
    }
    const isImmutable = decodedPath.startsWith("/assets/");
    const assetResponse = await serveFileIfSafe(rootReal, candidate, method, isImmutable);
    if (assetResponse) return assetResponse;
    if (decodedPath === "/assets" || decodedPath.startsWith("/assets/")) {
      return jsonError(404, "not_found", "asset not found");
    }
  }

  const indexPath = join(distDir, "index.html");
  const spaResponse = await serveFileIfSafe(rootReal, indexPath, method, false);
  if (spaResponse) return spaResponse;

  return jsonError(404, "not_found", "bundled webconsole index.html not found");
}

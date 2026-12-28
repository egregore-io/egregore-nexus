#!/usr/bin/env node
import { AsyncLocalStorage } from "node:async_hooks";
import { randomBytes, randomUUID } from "node:crypto";
import { createReadStream, existsSync } from "node:fs";
import { chmod, cp, mkdir, readFile, rename, rm, stat, unlink, writeFile } from "node:fs/promises";
import { createServer as createHttpServer } from "node:http";
import { createServer as createNetServer } from "node:net";
import { homedir } from "node:os";
import { dirname, extname, join, relative, resolve, sep } from "node:path";
import { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";
import { fileURLToPath, pathToFileURL } from "node:url";

const DEFAULT_PORT = 4100;
const FALLBACK_PORTS = Array.from({ length: 11 }, (_, i) => 4100 + i);
const FRONTEND_DIR = dirname(dirname(fileURLToPath(import.meta.url)));
const DIST_CLIENT_DIR = join(FRONTEND_DIR, "dist/client");
const DIST_SERVER_ENTRY = join(FRONTEND_DIR, "dist/server/server.js");
// The directory static assets are actually served from — repointed to the run-scoped
// dist snapshot when the packaged gateway boots (see snapshotDistForRun).
let servingClientDir = DIST_CLIENT_DIR;
// The run-scoped dist snapshot dir, if this run made one (packaged mode only).
let runDistDir = null;
const GATEWAY_CLOSE_TIMEOUT_MS =
  parsePositiveInt(process.env.NEXUS_GATEWAY_CLOSE_TIMEOUT_MS) ?? 5_000;
const SOCKET_LOCALITY_KEY = Symbol.for("nexus.gateway.socketLocality");

// Route handlers already return failures to callers. Rejections escaping that boundary
// are logged without terminating the serving process.
process.on("unhandledRejection", (error) => {
  console.error("[gateway-serve] unhandledRejection (non-fatal):", error);
});

const apiOnly = process.argv.includes("--api-only") || truthy(process.env.NEXUS_GATEWAY_API_ONLY);
const discoveryMode = resolveDiscoveryMode(apiOnly);
// Own termination from startup onward, including while discovery is being published.
let stopping = false;
const readiness = new AbortController();
let publication;
const acquiring = startGateway();
for (const signal of ["SIGINT", "SIGTERM"]) {
  process.on(signal, () => { void cleanupAndExit(); });
}
try {
  const { port, host } = await acquiring;
  if (!stopping) await waitForGateway(port, readiness);
  if (!stopping && discoveryMode === "write") {
    publication = writeGatewayDiscovery(port, process.pid, host);
    await publication;
  }
} catch (error) {
  if (!stopping) {
    console.error(error);
    await cleanupAndExit(1);
  }
}

async function startGateway() {
  const port = await resolvePort();
  const host = clean(process.env.HOST) ?? clean(process.env.NEXUS_GATEWAY_BIND) ?? "127.0.0.1";
  const runner = apiOnly
    ? await startApiOnlyGateway(port, host)
    : await startPackagedGateway(port, host);
  return { runner, port, host };
}

async function startApiOnlyGateway(port, host) {
  const packagedEntry = join(FRONTEND_DIR, "dist-gateway/headless.mjs");
  if (!existsSync(packagedEntry)) {
    throw new Error(
      "packaged Gateway entrypoint is missing; reinstall @egregore/nexus-gateway",
    );
  }
  const {
    createHeadlessGatewayServer,
    createMigrationAwareHeadlessGatewayServer,
    migrateHeadlessGatewayStore,
  } = await import(
    pathToFileURL(packagedEntry).href
  );
  // Gateway owns its own SQLite schema and auto_vacuum upgrades on boot (T-1866).
  if (typeof migrateHeadlessGatewayStore === "function") {
    await migrateHeadlessGatewayStore();
  }
  const server =
    typeof createMigrationAwareHeadlessGatewayServer === "function"
      ? await createMigrationAwareHeadlessGatewayServer()
      : await createHeadlessGatewayServer();
  const sockets = new Set();
  server.on("connection", (socket) => trackSocket(sockets, socket));
  server.on("upgrade", (_request, socket) => trackSocket(sockets, socket));
  try {
    await listen(server, port, host);
  } catch (error) {
    await server.shutdown();
    throw error;
  }
  process.stdout.write(`Nexus headless gateway listening on http://${host}:${port}\n`);
  return {
    async stop() {
      const shutdown = server.shutdown();
      let timedOut = false;
      await Promise.race([
        shutdown,
        delay(GATEWAY_CLOSE_TIMEOUT_MS).then(() => {
          timedOut = true;
        }),
      ]);
      if (!timedOut) return;
      server.closeAllConnections?.();
      destroyTrackedSockets(sockets);
      await shutdown;
    },
  };
}

function listen(server, port, host) {
  return new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(port, host, () => {
      server.off("error", reject);
      resolve();
    });
  });
}

// Packaged mode serves a run-scoped snapshot because deploys rebuild `dist/` in place
// while Node resolves hashed asset imports lazily. API-only mode uses its dedicated
// headless entrypoint and does not read the client build.
async function snapshotDistForRun() {
  const dir = join(FRONTEND_DIR, `.dist-run-${process.pid}`);
  await rm(dir, { recursive: true, force: true });
  runDistDir = dir;
  await cp(join(FRONTEND_DIR, "dist"), dir, { recursive: true });
  return dir;
}

async function removeRunDistSnapshot() {
  if (!runDistDir) return;
  const dir = runDistDir;
  runDistDir = null;
  try {
    await rm(dir, { recursive: true, force: true });
  } catch (error) {
    console.error("[gateway-serve] failed to remove dist snapshot:", error);
  }
}

async function startPackagedGateway(port, host) {
  const projectionBundle = join(FRONTEND_DIR, "dist-gateway/headless.mjs");
  if (!existsSync(projectionBundle)) {
    throw new Error(
      "packaged Gateway projection consumer is missing; run npm run build:gateway-package",
    );
  }
  const {
    attachGatewayRecording,
    attachHeadlessGatewayWs,
    closeSharedDaemonPushConnector,
    closeSharedHookDecisionsClient,
    closeGatewayStore,
    gatewayAcpOptions,
    guardGatewayBrowserRequest,
    releaseGatewayHotCacheBootstrap,
    sessionFanout,
    startDefaultGatewayCoreDeviceSyncRecovery,
    startGatewayHotCache,
    startGatewayHookService,
    startGatewayOutboundFanout,
    startGatewayProjectionService,
    stopDefaultGatewayCoreDeviceSyncRecovery,
    stopGatewayHotCache,
    stopGatewayHookService,
    stopGatewayProjectionService,
  } = await import(pathToFileURL(projectionBundle).href);
  // Start ONE shared 1 GiB HotCacheStore with persisted cursor pre-hydration and a bootstrap
  // pruning barrier so no fast consumer can unlink closed chunks before slower consumers register.
  const hotCache = await startGatewayHotCache({ pausePruningUntilReady: true });
  let hooks;
  let server;
  let wsAttachment;
  let recording;
  const sockets = new Set();

  async function stop() {
    const results = await Promise.allSettled([
      recording?.stop(),
      wsAttachment?.shutdown(),
      server?.listening && closeHttpServerWithDeadline(server, sockets, GATEWAY_CLOSE_TIMEOUT_MS),
    ]);
    sessionFanout.stopIntake();
    try {
      await sessionFanout.detachHotCache();
    } finally {
      try {
        await stopDefaultGatewayCoreDeviceSyncRecovery?.();
      } finally {
        try {
          await stopGatewayProjectionService();
        } finally {
          try {
            await stopGatewayHookService();
          } finally {
            try {
              await stopGatewayHotCache();
            } finally {
              closeSharedDaemonPushConnector();
              closeSharedHookDecisionsClient?.();
              await closeGatewayStore();
            }
          }
        }
      }
    }
    const failure = results.find(result => result.status === "rejected");
    if (failure) throw failure.reason;
  }

  try {
    hooks = await startGatewayHookService();
    await startGatewayOutboundFanout(hooks, hotCache);
    await startGatewayProjectionService({ afterReceipt: (event) => hooks.afterReceipt(event) });
    startDefaultGatewayCoreDeviceSyncRecovery?.();
    const distDir = await snapshotDistForRun();
    servingClientDir = join(distDir, "client");
    const handler = await loadPackagedServerHandler(join(distDir, "server/server.js"));
    const guardedHandler = (request) => guardGatewayBrowserRequest(request, handler);
    server = createHttpServer((req, res) => {
      void runWithSocketLocality(req, () => handlePackagedRequest(guardedHandler, req, res));
    });
    server.on("connection", (socket) => trackSocket(sockets, socket));
    server.on("upgrade", (_req, socket) => trackSocket(sockets, socket));
    wsAttachment = await attachHeadlessGatewayWs(server, { fetchHandler: guardedHandler, acp: await gatewayAcpOptions() });
    recording = attachGatewayRecording(server);
    releaseGatewayHotCacheBootstrap();
    await listen(server, port, host);
  } catch (error) {
    await stop();
    throw error;
  }
  process.stdout.write(`Nexus packaged gateway listening on http://${host}:${port}\n`);
  return { stop };
}

async function closeHttpServerWithDeadline(server, sockets, timeoutMs) {
  let closed = false;
  await new Promise((resolve) => {
    let timer;
    const done = () => {
      if (closed) return;
      closed = true;
      clearTimeout(timer);
      resolve();
    };
    timer = setTimeout(() => {
      server.closeAllConnections?.();
      destroyTrackedSockets(sockets);
      done();
    }, timeoutMs);
    try {
      server.close(done);
      server.closeIdleConnections?.();
    } catch {
      done();
    }
  });
}

function trackSocket(sockets, socket) {
  sockets.add(socket);
  socket.once("close", () => sockets.delete(socket));
}

function destroyTrackedSockets(sockets) {
  for (const socket of [...sockets]) {
    socket.destroy();
  }
}

function delay(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function loadPackagedServerHandler(serverEntry = DIST_SERVER_ENTRY) {
  const mod = await import(pathToFileURL(serverEntry).href);
  const entry = mod.default ?? mod.server ?? mod;
  const fetchHandler = typeof entry === "function" ? entry : entry?.fetch;
  if (typeof fetchHandler !== "function") {
    throw new Error(`packaged gateway entry has no fetch handler: ${serverEntry}`);
  }
  return fetchHandler.bind(entry);
}

async function handlePackagedRequest(handler, req, res) {
  const abort = new AbortController();
  // IncomingMessage 'close' also fires after a normal, fully read request body.
  const abortRequest = () => abort.abort();
  const abortResponse = () => { if (!res.writableFinished) abort.abort(); };
  req.once("aborted", abortRequest);
  res.once("close", abortResponse);
  if (req.aborted || res.destroyed) abort.abort();
  try {
    if (hasLocalIpcHeaders(req.headers)) {
      if (!isLoopbackSocketAddress(req.socket?.remoteAddress) || hasForwardedProxyHeaders(req.headers)) {
        await writeFetchResponse(
          res,
          json(
            {
              error: {
                code: "unauthorized",
                message: "local IPC auth is only permitted over a direct loopback socket",
              },
            },
            401,
          ),
        );
        return;
      }
    }
    if (await serveStaticAsset(req, res)) return;
    const request = await nodeRequestToFetch(req, abort.signal);
    const response = await handler(request);
    await writeFetchResponse(res, response);
  } catch (error) {
    if (isClientDisconnectError(error, req, res, abort.signal)) {
      return;
    }
    console.error(
      `[gateway-serve] unhandled gateway HTTP error on ${req.method ?? "GET"} ${(req.url ?? "/").split("?")[0]}:`,
      error,
    );
    if (isResponseClosed(res) || res.headersSent) {
      return;
    }
    const message = error instanceof Error ? error.message : "gateway request failed";
    await writeFetchResponse(res, json({ error: { code: "internal_error", message } }, 500));
  } finally {
    req.removeListener("aborted", abortRequest);
    res.removeListener("close", abortResponse);
  }
}

async function serveStaticAsset(req, res) {
  const method = req.method?.toUpperCase() ?? "GET";
  if (method !== "GET" && method !== "HEAD") return false;
  const url = new URL(req.url ?? "/", "http://localhost");
  if (url.pathname === "/") return false;
  let pathname;
  try {
    pathname = decodeURIComponent(url.pathname);
  } catch {
    return false;
  }
  const filePath = resolve(servingClientDir, pathname.replace(/^\/+/, ""));
  const clientRoot = resolve(servingClientDir);
  const rel = relative(clientRoot, filePath);
  if (rel.startsWith("..") || rel === "" || rel.includes(`..${sep}`)) return false;
  let fileStat;
  try {
    fileStat = await stat(filePath);
  } catch {
    return false;
  }
  if (!fileStat.isFile()) return false;

  res.statusCode = 200;
  res.setHeader("content-type", contentType(filePath));
  res.setHeader("content-length", String(fileStat.size));
  if (filePath.includes(`${sep}assets${sep}`)) {
    res.setHeader("cache-control", "public, max-age=31536000, immutable");
  }
  if (method === "HEAD") {
    res.end();
    return true;
  }
  const stream = createReadStream(filePath);
  stream.once("error", (error) => {
    res.destroy(error);
  });
  stream.pipe(res);
  return true;
}

async function nodeRequestToFetch(req, signal) {
  const host = req.headers.host ?? "127.0.0.1";
  const url = new URL(req.url ?? "/", `http://${host}`);
  const method = req.method ?? "GET";
  const headers = new Headers();
  for (const [key, value] of Object.entries(req.headers)) {
    if (Array.isArray(value)) {
      for (const entry of value) headers.append(key, entry);
    } else if (value !== undefined) {
      headers.set(key, value);
    }
  }

  const upper = method.toUpperCase();
  const hasBody = upper !== "GET" && upper !== "HEAD";
  return new Request(url, {
    method,
    headers,
    signal,
    body: hasBody ? req : undefined,
    duplex: hasBody ? "half" : undefined,
  });
}

function isResponseClosed(res) {
  return Boolean(
    res.destroyed || res.writableEnded || res.writableFinished || res.socket?.destroyed,
  );
}

function isClientDisconnectError(err, req, res, signal) {
  if (!(signal.aborted || req.destroyed || res.destroyed || res.writableEnded)) {
    return false;
  }
  const code = err?.code;
  const name = err instanceof Error ? err.name : "";
  const message = err instanceof Error ? err.message : "";
  return (
    code === "ERR_STREAM_PREMATURE_CLOSE" ||
    code === "ERR_STREAM_DESTROYED" ||
    code === "ERR_STREAM_WRITE_AFTER_END" ||
    code === "ECONNRESET" ||
    code === "EPIPE" ||
    code === "ABORT_ERR" ||
    name === "AbortError" ||
    message === "Premature close" ||
    message === "Cannot pipe to a closed or destroyed stream"
  );
}

async function writeFetchResponse(res, response) {
  if (isResponseClosed(res)) {
    await response.body?.cancel().catch(() => {});
    return;
  }
  if (!res.headersSent) {
    res.statusCode = response.status;
    const setCookies = response.headers.getSetCookie();
    response.headers.forEach((value, key) => {
      if (key.toLowerCase() === "set-cookie") return;
      res.setHeader(key, value);
    });
    if (setCookies.length > 0) {
      res.setHeader("set-cookie", setCookies);
    }
  }
  if (!response.body) {
    if (!isResponseClosed(res)) res.end();
    return;
  }
  if (isResponseClosed(res)) {
    await response.body.cancel().catch(() => {});
    return;
  }
  // Keep request cancellation linked through the whole response, including idle SSE.
  await pipeline(Readable.fromWeb(response.body), res);
}

function json(body, status = 200) {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json" },
  });
}

function hasLocalIpcHeaders(headers) {
  return (
    headers["x-nexus-local-ipc-token"] !== undefined ||
    headers["x-nexus-client-key"] !== undefined
  );
}

function hasForwardedProxyHeaders(headers) {
  if (
    headers["x-forwarded-for"] !== undefined ||
    headers.forwarded !== undefined ||
    headers["x-real-ip"] !== undefined ||
    headers["x-forwarded-host"] !== undefined ||
    headers["x-forwarded-proto"] !== undefined ||
    headers.via !== undefined
  ) {
    return true;
  }
  return Object.entries(headers).some(
    ([name, value]) => value !== undefined && name.toLowerCase().startsWith("x-forwarded-"),
  );
}

function isLoopbackSocketAddress(address) {
  if (typeof address !== "string") return false;
  const cleaned = address.trim().split("%", 1)[0]?.toLowerCase() ?? "";
  if (!cleaned) return false;
  if (cleaned === "::1") return true;
  const ipAddress = cleaned.startsWith("::ffff:") ? cleaned.slice("::ffff:".length) : cleaned;
  return /^127\.(?:25[0-5]|2[0-4]\d|1?\d?\d)\.(?:25[0-5]|2[0-4]\d|1?\d?\d)\.(?:25[0-5]|2[0-4]\d|1?\d?\d)$/.test(ipAddress);
}

function contentType(path) {
  switch (extname(path).toLowerCase()) {
    case ".css":
      return "text/css; charset=utf-8";
    case ".html":
      return "text/html; charset=utf-8";
    case ".js":
      return "text/javascript; charset=utf-8";
    case ".json":
      return "application/json; charset=utf-8";
    case ".svg":
      return "image/svg+xml";
    case ".wasm":
      return "application/wasm";
    default:
      return "application/octet-stream";
  }
}

async function resolvePort() {
  const explicit = parsePort(process.env.NEXUS_GATEWAY_PORT);
  if (explicit !== undefined) {
    if (!(await isPortAvailable(explicit))) {
      throw new Error(`NEXUS_GATEWAY_PORT ${explicit} is already in use`);
    }
    return explicit;
  }
  for (const candidate of FALLBACK_PORTS) {
    if (await isPortAvailable(candidate)) return candidate;
  }
  throw new Error("no free Nexus gateway port in range 4100-4110");
}

async function waitForGateway(port, controller) {
  const { signal } = controller;
  const healthUrl = `http://127.0.0.1:${port}/api/v1/health`;
  const capabilitiesUrl = `http://127.0.0.1:${port}/api/v1/capabilities`;
  // A first start prepares every plugin's storage, which can outlast the limit on a slow computer.
  // The server says so meanwhile; only silence or a missing route table counts against the limit.
  const timeout = setTimeout(() => controller.abort(), 10_000);
  const migrationDeadline = Date.now() + 300_000;
  let lastHealth = "not reached";
  let lastCapabilities = "not reached";
  try {
    while (!signal.aborted) {
      try {
        const health = await fetch(healthUrl, { signal });
        if (health.headers.get("x-nexus-gateway-state") === "migrating" && Date.now() < migrationDeadline) {
          timeout.refresh();
        }
        const capabilities = await fetch(capabilitiesUrl, { signal });
        lastHealth = `${health.status} ${await health.text()}`;
        lastCapabilities = `${capabilities.status} ${await capabilities.text()}`;
        // Remote-human mode intentionally denies anonymous reads. A typed 401/403 still proves
        // that the packed route table is bound; authenticated health is exercised by its caller.
        if (health.status < 500 && capabilities.status < 500) return;
      } catch (error) {
        if (signal.aborted) break;
        lastHealth = error instanceof Error ? error.message : String(error);
        // Keep polling until the generated server finishes binding and its route table is ready.
      }
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
  } finally {
    clearTimeout(timeout);
  }
  throw new Error(
    `gateway did not become ready on port ${port} ` +
    `(health=${lastHealth}; capabilities=${lastCapabilities})`,
  );
}

async function writeGatewayDiscovery(port, pid, host) {
  const home = process.env.NEXUS_HOME ?? join(homedir(), ".nexus");
  const instanceId = await loadOrCreateInstanceId(home);
  const urlHost = host.includes(":") && !host.startsWith("[") ? `[${host}]` : host;
  const record = {
    instanceId,
    url: `http://${urlHost}:${port}`,
    port,
    authMode: resolveAuthMode(),
    pid,
    boundAt: Date.now(),
    localBusToken: randomBytes(32).toString("base64url"),
  };
  await atomicJsonWrite(join(home, "gateway.json"), record);
  return record;
}

async function removeGatewayDiscovery(record) {
  const home = process.env.NEXUS_HOME ?? join(homedir(), ".nexus");
  const path = join(home, "gateway.json");
  try {
    const current = JSON.parse(await readFile(path, "utf8"));
    if (
      current.instanceId === record.instanceId &&
      current.pid === record.pid &&
      current.port === record.port &&
      current.boundAt === record.boundAt
    ) {
      await unlink(path);
    }
  } catch {
    // Missing or malformed discovery needs no cleanup.
  }
}

async function cleanupAndExit(code = 0) {
  if (stopping) return;
  stopping = true;
  readiness.abort();
  // Leave time for the recording drain (60 s) and connection cleanup inside
  // systemd's 90 s stop timeout. A stuck dependency must produce a failed stop.
  const deadline = setTimeout(() => {
    process.stderr.write("Nexus Gateway shutdown exceeded its deadline\n");
    process.exit(1);
  }, 75_000);
  try {
    const { runner } = await acquiring;
    // Discovery I/O may already be in flight. Start the drain independently.
    const results = await Promise.allSettled([
      runner.stop(),
      publication?.then(removeGatewayDiscovery),
    ]);
    if (results.some(result => result.status === "rejected")) code = 1;
  } catch {
    code = 1;
  } finally {
    if (code) process.stderr.write("Nexus Gateway shutdown failed\n");
    await removeRunDistSnapshot();
    clearTimeout(deadline);
    process.exit(code);
  }
}

function resolveDiscoveryMode(apiOnly) {
  const explicit = clean(valueForArg("--discovery")) ?? clean(process.env.NEXUS_GATEWAY_DISCOVERY);
  if (explicit) {
    if (explicit === "write" || explicit === "none") return explicit;
    throw new Error(`invalid gateway discovery mode: ${explicit}; expected write or none`);
  }
  return apiOnly ? "none" : "write";
}

function valueForArg(name) {
  const prefix = `${name}=`;
  const match = process.argv.find((arg) => arg.startsWith(prefix));
  return match ? match.slice(prefix.length) : undefined;
}

async function loadOrCreateInstanceId(home) {
  const path = join(home, "instance.json");
  try {
    const parsed = JSON.parse(await readFile(path, "utf8"));
    if (parsed.instanceId) return parsed.instanceId;
  } catch {
    // Missing or malformed instance files are repaired below.
  }
  const instanceId = `inst_${randomUUID().replaceAll("-", "")}`;
  await atomicJsonWrite(path, { instanceId });
  return instanceId;
}

async function atomicJsonWrite(path, value) {
  await mkdir(dirname(path), { recursive: true });
  const tmp = `${path}.tmp-${process.pid}-${Date.now()}`;
  await writeFile(tmp, `${JSON.stringify(value, null, 2)}\n`, {
    encoding: "utf8",
    mode: 0o600,
  });
  await chmod(tmp, 0o600);
  await rename(tmp, path);
}

function runWithSocketLocality(req, fn) {
  const g = globalThis;
  if (!g[SOCKET_LOCALITY_KEY]) {
    g[SOCKET_LOCALITY_KEY] = new AsyncLocalStorage();
  }
  return g[SOCKET_LOCALITY_KEY].run(
    {
      remoteAddress: req.socket?.remoteAddress ?? null,
      forwarded: hasForwardedProxyHeaders(req.headers),
    },
    fn,
  );
}

function resolveAuthMode() {
  const explicit = clean(process.env.NEXUS_WEB_AUTH_MODE);
  if (explicit) {
    const value = explicit.toLowerCase();
    if (value === "local" || value === "local-operator") return "local";
    if (value === "remote" || value === "remote-human" || value === "remote-agent") {
      return "remote";
    }
    throw new Error(
      `invalid NEXUS_WEB_AUTH_MODE: ${explicit}; ` +
      "expected local, local-operator, remote, remote-human, or remote-agent",
    );
  }
  if (truthy(process.env.NEXUS_WEB_ALLOW_REMOTE) || truthy(process.env.NEXUS_ALLOW_REMOTE)) {
    return "remote";
  }
  const publicUrl = clean(process.env.NEXUS_WEB_PUBLIC_URL) ?? clean(process.env.NEXUS_PUBLIC_URL);
  if (publicUrl && !isLoopbackUrl(publicUrl)) return "remote";
  const bind = clean(process.env.NEXUS_WEB_BIND) ?? clean(process.env.NEXUS_GATEWAY_BIND) ?? clean(process.env.HOST);
  if (bind && !isLoopbackBind(bind)) return "remote";
  return "local";
}

function parsePort(value) {
  const cleaned = clean(value);
  if (!cleaned) return undefined;
  const port = Number(cleaned);
  if (!Number.isInteger(port) || port <= 0 || port > 65535) {
    throw new Error(`invalid NEXUS_GATEWAY_PORT: ${value}`);
  }
  return port;
}

function parsePositiveInt(value) {
  const cleaned = clean(value);
  if (!cleaned) return undefined;
  const parsed = Number(cleaned);
  return Number.isInteger(parsed) && parsed > 0 ? parsed : undefined;
}

function truthy(value) {
  const v = clean(value)?.toLowerCase();
  return v === "1" || v === "true" || v === "yes" || v === "on";
}

function clean(value) {
  const trimmed = value?.trim();
  return trimmed ? trimmed : undefined;
}

function isLoopbackUrl(raw) {
  try {
    const url = new URL(raw);
    return isLoopbackHost(url.hostname);
  } catch {
    return isLoopbackBind(raw);
  }
}

function isLoopbackBind(raw) {
  const host = parseBindHost(raw);
  return host ? isLoopbackHost(host) : true;
}

function parseBindHost(raw) {
  const value = raw.trim();
  if (!value) return undefined;
  if (value.startsWith("[")) {
    const end = value.indexOf("]");
    return end === -1 ? value : value.slice(0, end + 1);
  }
  const withoutProtocol = value.includes("://") ? new URL(value).hostname : value;
  const colon = withoutProtocol.indexOf(":");
  return colon === -1 ? withoutProtocol : withoutProtocol.slice(0, colon);
}

function isLoopbackHost(host) {
  return ["localhost", "127.0.0.1", "::1", "[::1]"].includes(host.toLowerCase());
}

function isPortAvailable(port) {
  return new Promise((resolve) => {
    const server = createNetServer();
    server.once("error", () => resolve(false));
    server.once("listening", () => server.close(() => resolve(true)));
    server.listen(port, "127.0.0.1");
  });
}

// @vitest-environment node
import { spawn } from "node:child_process";
import { once } from "node:events";
import { cp, mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vitest";

async function fixture(serverModule: string, options: { discoveryDirectory?: boolean; packagedHandler?: string } = {}) {
  const home = await mkdtemp(join(tmpdir(), "gateway-sigterm-"));
  const probe = createServer();
  probe.listen(0, "127.0.0.1");
  await once(probe, "listening");
  const port = (probe.address() as { port: number }).port;
  await new Promise<void>(resolve => probe.close(() => resolve()));
  await cp(new URL("../../../scripts/", import.meta.url), join(home, "scripts"), { recursive: true });
  await mkdir(join(home, "dist-gateway"));
  await writeFile(join(home, "dist-gateway/headless.mjs"), serverModule);
  if (options.packagedHandler) {
    await mkdir(join(home, "dist/server"), { recursive: true });
    await writeFile(join(home, "dist/server/server.js"), options.packagedHandler);
  }
  if (options.discoveryDirectory) await mkdir(join(home, "gateway.json"));
  const script = options.packagedHandler ? "gateway-serve.mjs" : "nexus-gateway.mjs";
  const child = spawn(process.execPath, [join(home, "scripts", script)], {
    cwd: home, env: { HOME: home, NEXUS_HOME: home, HOST: "127.0.0.1", NEXUS_GATEWAY_PORT: String(port) },
    stdio: ["ignore", "ignore", "pipe"],
  });
  let output = "";
  child.stderr.setEncoding("utf8").on("data", chunk => { output += chunk; });
  const closed = once(child, "close");
  return { home, port, child, closed, get output() { return output; }, async dispose() {
    if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
    await closed;
    await rm(home, { recursive: true, force: true });
  } };
}

const posix = it.skipIf(process.platform === "win32");
posix("exits once with failure when the recording flush rejects on SIGTERM", async () => {
  const f = await fixture(`
    import { createServer } from "node:http";
    export function createHeadlessGatewayServer() {
      return Object.assign(createServer((_req, res) => res.end("ready")), {
        async shutdown() {
          process.stderr.write("fixture:draining\\n");
          await new Promise(resolve => setTimeout(resolve, 100));
          throw Error("fixture:flush-failed");
        }
      });
    }`);
  const { home, child, closed } = f;
  try {
    await vi.waitFor(async () => expect(JSON.parse(await readFile(join(home, "gateway.json"), "utf8")).pid).toBe(child.pid));
    child.kill("SIGTERM");
    await vi.waitFor(() => expect(f.output).toContain("fixture:draining"), { interval: 5 });
    child.kill("SIGTERM");
    await vi.waitFor(() => expect(child.exitCode).toBe(1), { timeout: 2000 });
    expect(await closed).toEqual([1, null]);
    expect(f.output.match(/fixture:draining/g)).toHaveLength(1);
    expect(f.output).not.toContain("unhandledRejection");
  } finally { await f.dispose(); }
});

const startupFixture = (holdProbe: boolean) => `
  import { createServer } from "node:http";
  export function createHeadlessGatewayServer() {
    const server = createServer((req, res) => {
      if (req.url.includes("health") && ${holdProbe}) {
        process.stderr.write("probe held\\n");
        return;
      }
      res.end("ready");
    });
    server.shutdown = async () => {
      server.close();
      process.stderr.write("draining\\n");
      await new Promise(resolve => setTimeout(resolve, 300));
      process.stderr.write("joined\\n");
    };
    return server;
  }`;

posix("starts the drain and closes intake while readiness is pending", async () => {
  const f = await fixture(startupFixture(true));
  try {
    await vi.waitFor(() => expect(f.output).toContain("probe held"));
    const fresh = `http://127.0.0.1:${f.port}/fresh`;
    expect((await fetch(fresh)).status).toBe(200);
    f.child.kill("SIGTERM");
    await vi.waitFor(() => expect(f.output).toContain("draining"));
    await expect(fetch(fresh)).rejects.toThrow();
    expect(await f.closed).toEqual([0, null]);
    expect(f.output).toContain("joined");
  } finally { await f.dispose(); }
});

posix("joins acquired services when discovery publication fails", async () => {
  const f = await fixture(startupFixture(false), { discoveryDirectory: true });
  try {
    expect(await f.closed).toEqual([1, null]);
    expect(f.output).toContain("joined");
  } finally { await f.dispose(); }
});

posix("closes packaged HTTP intake while the recorder drains, then joins shared services", async () => {
  const f = await fixture(`
    export const authorizeGatewayAcp = () => true;
    export const gatewayAcpOptions = async () => ({ authorize: authorizeGatewayAcp });
    export const guardGatewayBrowserRequest = (request, handler) => handler(request);
    export const startGatewayHotCache = async () => ({});
    export const releaseGatewayHotCacheBootstrap = () => {};
    export const stopGatewayHotCache = async () => {};
    export const startGatewayOutboundFanout = async () => {};
    export const sessionFanout = { stopIntake() {}, async detachHotCache() {} };
    export const startGatewayHookService = () => ({});
    export const startGatewayProjectionService = () => {};
    export const attachHeadlessGatewayWs = () => ({ shutdown() { console.error("ws closing"); } });
    export const attachGatewayRecording = () => ({ async stop() {
      console.error("draining");
      await new Promise(resolve => setTimeout(resolve, 350));
      console.error("recorder joined");
    } });
    export const stopGatewayHookService = () => console.error("hooks joined");
    export const stopGatewayProjectionService = () => console.error("projection joined");
    export const closeSharedDaemonPushConnector = () => console.error("connector closed");
    export const closeGatewayStore = async () => {};`, {
    packagedHandler: `export default async request => {
      if (new URL(request.url).pathname.includes("health")) {
        console.error("probe held");
        await new Promise(() => {});
      }
      return new Response("ready");
    }`,
  });
  try {
    await vi.waitFor(() => expect(f.output).toContain("probe held"));
    const fresh = `http://127.0.0.1:${f.port}/fresh`;
    expect(await (await fetch(fresh)).text()).toBe("ready");
    f.child.kill("SIGTERM");
    await vi.waitFor(() => expect(f.output).toContain("draining"));
    await expect(fetch(fresh)).rejects.toThrow();
    expect(await f.closed).toEqual([0, null]);
    expect(f.output).toMatch(/ws closing[\s\S]*recorder joined[\s\S]*projection joined[\s\S]*hooks joined[\s\S]*connector closed/);
  } finally { await f.dispose(); }
});

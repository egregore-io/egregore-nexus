import { constants } from "node:fs";
import { access, readFile } from "node:fs/promises";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, test } from "vitest";

const root = resolve(dirname(fileURLToPath(import.meta.url)), "../../..");

describe("public gateway package contract", () => {
  test("publishes Gateway plus its bundled WebUI and installs the native CLI", async () => {
    const manifest = JSON.parse(await readFile(join(root, "package.json"), "utf8"));
    const version = (await readFile(join(root, "../VERSION"), "utf8")).trim();

    expect(manifest.name).toBe("@egregore/nexus-gateway");
    expect(manifest.version).toBe(version);
    expect(manifest.private).toBe(false);
    expect(manifest.license).toBe("Apache-2.0");
    expect(manifest.engines?.node).toBe(">=20");
    expect(manifest.bin?.nexus).toBe("scripts/nexus.mjs");
    expect(manifest.bin?.["nexus-gateway"]).toBe("scripts/nexus-gateway.mjs");
    expect(manifest.bin?.["nexus-link"]).toBe("scripts/nexus-link.mjs");
    expect(manifest.bin?.["nexus-webui"]).toBe("webconsole/bin/nexus-webui.mjs");
    expect(manifest.dependencies?.["@egregore/nexus-cli"]).toBe(version);
    expect(Object.keys(manifest.dependencies)).toEqual(["@egregore/nexus-cli"]);
    expect(manifest.optionalDependencies).toEqual(Object.fromEntries([
      "linux-x64-gnu", "linux-arm64-gnu", "darwin-x64", "darwin-arm64", "win32-x64-msvc",
    ].map(target => [`@libsql/${target}`, "0.5.29"])));
    for (const dependency of ["react", "@tanstack/react-router", "@libsql/client", "libsql", "ws", "zod"]) {
      expect(manifest.devDependencies[dependency]).toBeDefined();
    }
    expect(manifest.files).toEqual([
      "config/relays.json",
      "dist-gateway/headless.mjs",
      "dist-gateway/sqlite-worker.mjs",
      "dist-gateway/THIRD_PARTY_NOTICES.txt",
      "nexus-plugin.json.template",
      "scripts/gateway-serve-impl.mjs",
      "scripts/gateway-serve.mjs",
      "scripts/nexus-gateway.mjs",
      "scripts/nexus-link.mjs",
      "scripts/nexus.mjs",
      "webconsole/bin/nexus-webui.mjs",
      "webconsole/lib/lifecycle.mjs",
      "webconsole/dist",
    ]);
    expect(manifest.scripts?.prepack).toContain("webconsole:build");
    expect(manifest.scripts?.["build:gateway-package"]).toContain("scripts/build-gateway-package.mjs");

    const bin = join(root, manifest.bin["nexus-gateway"]);
    await access(bin, constants.X_OK);
    const source = await readFile(bin, "utf8");
    expect(source).toContain('"--api-only"');
    expect(source).toContain('"--discovery=write"');

    const serveSource = await readFile(join(root, "scripts/gateway-serve-impl.mjs"), "utf8");
    expect(serveSource).not.toContain("../src/server/");
    expect(serveSource).toContain("attachHeadlessGatewayWs");
    expect(serveSource).toContain("guardGatewayBrowserRequest");
    expect(serveSource).toContain(
      "const guardedHandler = (request) => guardGatewayBrowserRequest(request, handler)",
    );
    expect(serveSource).toContain("handlePackagedRequest(guardedHandler, req, res)");
    expect(serveSource).toContain(
      "await attachHeadlessGatewayWs(server, { fetchHandler: guardedHandler, acp: await gatewayAcpOptions() })",
    );
    expect(serveSource).not.toContain("tsx/cli");
    expect(serveSource).not.toContain("src/server");
    expect(serveSource).not.toContain("spawn(process.execPath");
    expect(serveSource).toContain("await createHeadlessGatewayServer()");
    expect(serveSource).not.toContain("NEXUS_ACP_CONTEXT_ALIASES");
    expect(serveSource).toContain('join(FRONTEND_DIR, "dist-gateway/headless.mjs")');
    expect(serveSource).toContain('value === "local-operator"');
    expect(serveSource).toContain('value === "remote-human"');
    expect(serveSource).toContain('value === "remote-agent"');
    expect(serveSource).toContain("writeGatewayDiscovery(port, process.pid, host)");
    expect(serveSource).not.toContain("writeGatewayDiscovery(port, runner.pid)");
  });
});

// @vitest-environment node
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { inspectProxyConfig } from "./adminProxy";

const tempDirs: string[] = [];

function makeTempHome(): string {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "nexus-admin-proxy-"));
  tempDirs.push(dir);
  fs.mkdirSync(path.join(dir, "plugins"), { recursive: true });
  return dir;
}

afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop()!;
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

describe("inspectProxyConfig (manifest v2 ownedFiles & fail-closed stateDir)", () => {
  it("reads manifest v2 Array<{file,...}> ownedFiles inside plugin stateDir", () => {
    const home = makeTempHome();
    fs.mkdirSync(path.join(home, "proxy-state"), { recursive: true });
    fs.writeFileSync(
      path.join(home, "proxy-state", "routing.json"),
      JSON.stringify({
        upstreams: {
          "anthropic.messages": { baseUrl: "https://api.anthropic.com" },
          "openai.responses": { baseUrl: "https://api.openai.com" },
          unknown_proto: { baseUrl: "https://example.com" },
        },
      }),
    );
    fs.writeFileSync(
      path.join(home, "plugins", "registry.json"),
      JSON.stringify({
        schemaVersion: 1,
        plugins: {
          "routing-plugin": {
            id: "routing-plugin",
            state: "enabled",
            stateDir: "proxy-state",
            installDir: path.join(home, "plugins", "routing-plugin"),
            manifest: {
              schemaVersion: 2,
              id: "routing-plugin",
              package: "@egregore/nexus-proxy",
              version: "0.3.0",
              binary: "bin/nexus-proxy",
              stateDir: "proxy-state",
              capabilities: ["proxy.routing"],
              storage: {
                prefix: "proxy_",
                ownedFiles: [
                  {
                    file: "routing.json",
                    format: "json",
                    mode: "0600",
                    purpose: "routing config",
                  },
                ],
              },
            },
          },
        },
      }),
    );

    expect(inspectProxyConfig(home)).toEqual({
      configured: true,
      configuredProtocols: ["anthropic.messages", "openai.responses"],
    });
  });

  it("fails closed (configured: false) when stateDir is null even if a directory matching plugin id exists", () => {
    const home = makeTempHome();
    // Create a directory named after the plugin id to prove we never fall back to record.id.
    fs.mkdirSync(path.join(home, "routing-plugin"), { recursive: true });
    fs.writeFileSync(
      path.join(home, "routing-plugin", "routing.json"),
      JSON.stringify({ upstreams: { anthropic: {} } }),
    );
    fs.writeFileSync(
      path.join(home, "plugins", "registry.json"),
      JSON.stringify({
        schemaVersion: 1,
        plugins: {
          "routing-plugin": {
            id: "routing-plugin",
            state: "enabled",
            stateDir: null,
            installDir: path.join(home, "plugins", "routing-plugin"),
            manifest: {
              schemaVersion: 2,
              id: "routing-plugin",
              package: "@egregore/nexus-proxy",
              version: "0.3.0",
              binary: "bin/nexus-proxy",
              stateDir: null,
              capabilities: ["proxy.routing"],
              storage: {
                prefix: "proxy_",
                ownedFiles: [
                  {
                    file: "routing.json",
                    format: "json",
                    mode: "0600",
                    purpose: "routing config",
                  },
                ],
              },
            },
          },
        },
      }),
    );

    expect(inspectProxyConfig(home)).toEqual({
      configured: false,
      configuredProtocols: [],
    });
  });

  it("fails closed (configured: false) when no owned JSON file exists or ownedFiles uses traversal/invalid entries", () => {
    const home = makeTempHome();
    fs.mkdirSync(path.join(home, "proxy-state"), { recursive: true });
    fs.writeFileSync(path.join(home, "escape.json"), JSON.stringify({ upstreams: { anthropic: {} } }));
    fs.writeFileSync(
      path.join(home, "plugins", "registry.json"),
      JSON.stringify({
        schemaVersion: 1,
        plugins: {
          "routing-plugin": {
            id: "routing-plugin",
            state: "enabled",
            stateDir: "proxy-state",
            installDir: path.join(home, "plugins", "routing-plugin"),
            manifest: {
              schemaVersion: 2,
              id: "routing-plugin",
              package: "@egregore/nexus-proxy",
              version: "0.3.0",
              binary: "bin/nexus-proxy",
              stateDir: "proxy-state",
              capabilities: ["proxy.routing"],
              storage: {
                prefix: "proxy_",
                ownedFiles: [
                  { file: "../escape.json", format: "json", mode: "0600", purpose: "bad" },
                  { file: "missing.json", format: "json", mode: "0600", purpose: "missing" },
                ],
              },
            },
          },
        },
      }),
    );

    expect(inspectProxyConfig(home)).toEqual({
      configured: false,
      configuredProtocols: [],
    });
  });

  it("fails closed (configured: false) when stateDir is a symlink", () => {
    const home = makeTempHome();
    const targetDir = fs.mkdtempSync(path.join(os.tmpdir(), "nexus-proxy-symlink-target-"));
    tempDirs.push(targetDir);
    fs.writeFileSync(
      path.join(targetDir, "routing.json"),
      JSON.stringify({ upstreams: { anthropic: {} } }),
    );
    fs.symlinkSync(targetDir, path.join(home, "proxy-link"));
    fs.writeFileSync(
      path.join(home, "plugins", "registry.json"),
      JSON.stringify({
        schemaVersion: 1,
        plugins: {
          "routing-plugin": {
            id: "routing-plugin",
            state: "enabled",
            stateDir: "proxy-link",
            installDir: path.join(home, "plugins", "routing-plugin"),
            manifest: {
              schemaVersion: 2,
              id: "routing-plugin",
              package: "@egregore/nexus-proxy",
              version: "0.3.0",
              binary: "bin/nexus-proxy",
              stateDir: "proxy-link",
              capabilities: ["proxy.routing"],
              storage: {
                prefix: "proxy_",
                ownedFiles: [
                  { file: "routing.json", format: "json", mode: "0600", purpose: "routing config" },
                ],
              },
            },
          },
        },
      }),
    );

    expect(inspectProxyConfig(home)).toEqual({
      configured: false,
      configuredProtocols: [],
    });
  });
});

// @vitest-environment node
import { createHash } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { resolveIdentitiesBinary } from "../accounts/provider";
import { createMcpHubDiscovery } from "../mcp/hubDiscovery";
// @ts-expect-error untyped Node .mjs release gate script
import { checkRegisteredPluginCapabilities } from "../../../../scripts/lib/plugin-registry-gate.mjs";

const tempDirs: string[] = [];

function makeTempHome(): string {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "nexus-8365-to-8366-"));
  fs.chmodSync(dir, 0o700);
  tempDirs.push(dir);
  return dir;
}

afterEach(() => {
  while (tempDirs.length > 0) {
    fs.rmSync(tempDirs.pop()!, { recursive: true, force: true });
  }
});

describe("8.3.65 -> 8.3.66 upgrade transition contract", () => {
  it("fails closed & fails release gate on an accounts-only registry, then resolves identities.carrier + mcp.hub once registered", async () => {
    const home = makeTempHome();
    fs.mkdirSync(path.join(home, "plugins"), { recursive: true, mode: 0o700 });
    fs.mkdirSync(path.join(home, "mcp-hub"), { recursive: true, mode: 0o700 });
    fs.writeFileSync(path.join(home, "mcp-hub", "admin.token"), "tok-8366\n");
    fs.writeFileSync(
      path.join(home, "mcp-hub", "hub.json"),
      JSON.stringify({
        ready: true,
        adminBaseUrl: "http://127.0.0.1:4102",
        adminTokenPath: "admin.token",
      }),
    );

    // 1) Pre-upgrade 8.3.65 shape: registry.json holds ONLY accounts.
    fs.writeFileSync(
      path.join(home, "plugins", "registry.json"),
      JSON.stringify({
        schemaVersion: 1,
        plugins: {
          accounts: {
            id: "accounts",
            state: "enabled",
            stateDir: "accounts",
            installDir: path.join(home, "plugins", "accounts"),
            manifest: {
              schemaVersion: 1,
              id: "accounts",
              package: "@egregore/nexus-accounts",
              version: "0.1.0",
              cliSubcommand: "accounts",
              binary: "bin/nexus-accounts",
              capabilities: ["accounts.provider"],
            },
          },
        },
      }),
    );

    const preGate = checkRegisteredPluginCapabilities(home);
    expect(preGate.ok).toBe(false);
    expect(preGate.missing).toEqual(["identities.carrier", "mcp.hub"]);

    const diagnostics: Array<{ event: string; reason: string }> = [];
    const resolveHub = createMcpHubDiscovery({
      env: {},
      nexusHome: home,
      onDiagnostic: (d) => diagnostics.push(d),
    });
    expect(await resolveHub()).toBeNull();
    expect(diagnostics).toEqual([
      expect.objectContaining({
        event: "gateway.mcp_hub.discovery_unavailable",
        reason: "no_enabled_plugin_with_capability",
      }),
    ]);
    expect(() => resolveIdentitiesBinary(home)).toThrow(/identities\.carrier/);

    // 2) Post-upgrade 8.3.66 shape: identities (identities.carrier) + mcp-hub (mcp.hub) registered & enabled.
    const idBin = path.join(home, "plugins", "identities", "bin", "nexus-identities");
    fs.mkdirSync(path.dirname(idBin), { recursive: true, mode: 0o755 });
    fs.writeFileSync(idBin, "#!/bin/sh\necho ok\n", { mode: 0o755 });
    fs.chmodSync(idBin, 0o755);
    const idSha = createHash("sha256").update(fs.readFileSync(idBin)).digest("hex");

    fs.writeFileSync(
      path.join(home, "plugins", "registry.json"),
      JSON.stringify({
        schemaVersion: 1,
        plugins: {
          accounts: {
            id: "accounts",
            state: "enabled",
            stateDir: "accounts",
            installDir: path.join(home, "plugins", "accounts"),
            manifest: {
              schemaVersion: 2,
              id: "accounts",
              package: "@egregore/nexus-accounts",
              version: "0.3.0",
              cliSubcommand: "accounts",
              binary: "bin/nexus-accounts",
              capabilities: ["accounts.provider"],
            },
          },
          identities: {
            id: "identities",
            state: "enabled",
            stateDir: "identities",
            installDir: path.join(home, "plugins", "identities"),
            manifest: {
              schemaVersion: 2,
              id: "identities",
              package: "@egregore/nexus-identities",
              version: "0.3.0",
              binary: "bin/nexus-identities",
              stateDir: "identities",
              capabilities: ["identities.carrier"],
              files: { "bin/nexus-identities": idSha },
            },
          },
          "mcp-hub": {
            id: "mcp-hub",
            state: "enabled",
            stateDir: "mcp-hub",
            installDir: path.join(home, "plugins", "mcp-hub"),
            manifest: {
              schemaVersion: 2,
              id: "mcp-hub",
              package: "@egregore/nexus-mcp-hub",
              version: "0.3.0",
              binary: "bin/nexus-mcp-hub",
              stateDir: "mcp-hub",
              capabilities: ["mcp.hub"],
            },
          },
        },
      }),
    );

    const postGate = checkRegisteredPluginCapabilities(home);
    expect(postGate.ok).toBe(true);
    expect(postGate.missing).toEqual([]);
    expect(resolveIdentitiesBinary(home)).toBe(fs.realpathSync(idBin));
    expect(await resolveHub()).toEqual({
      baseUrl: "http://127.0.0.1:4102",
      adminToken: "tok-8366",
    });
  });
});

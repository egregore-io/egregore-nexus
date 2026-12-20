// @vitest-environment node
import { createHash } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import {
  createPluginAccountsProvider,
  resolveIdentitiesBinary,
} from "./provider";

const tempDirs: string[] = [];

function makeTempDir(prefix: string): string {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), prefix));
  fs.chmodSync(dir, 0o700);
  tempDirs.push(dir);
  return dir;
}

function writeExecutableScript(filePath: string, body: string, mode = 0o755): string {
  fs.mkdirSync(path.dirname(filePath), { recursive: true, mode: 0o755 });
  fs.writeFileSync(filePath, body, { mode });
  fs.chmodSync(filePath, mode);
  return filePath;
}

/**
 * Self-contained fixture implementing the `nexus-identities attach-account` persistence contract
 * in an isolated `$NEXUS_HOME` (never touches live `~/.nexus`).
 */
function makeIdentitiesFixtureScript(): string {
  return `#!${process.execPath}
const fs = require("node:fs");
const path = require("node:path");

const nexusHome = process.env.NEXUS_HOME;
if (!nexusHome) {
  process.stderr.write("NEXUS_HOME missing\\n");
  process.exit(1);
}
const argv = process.argv.slice(2);
const cmd = argv[0];
if (cmd !== "attach-account") {
  process.stderr.write("unsupported command\\n");
  process.exit(1);
}
let replace = false;
const positional = [];
let afterDashDash = false;
for (let i = 1; i < argv.length; i++) {
  const arg = argv[i];
  if (!afterDashDash && arg === "--") {
    afterDashDash = true;
    continue;
  }
  if (!afterDashDash && arg === "--json") continue;
  if (!afterDashDash && arg === "--replace") {
    replace = true;
    continue;
  }
  positional.push(arg);
}
const [agentId, accountId] = positional;
const accountsMetaPath = path.join(nexusHome, "accounts-fixture.json");
const accountsMeta = JSON.parse(fs.readFileSync(accountsMetaPath, "utf8"));
const harness = accountsMeta[accountId];
if (!harness) {
  process.stderr.write(JSON.stringify({ error: { code: 404, message: "unknown account" } }));
  process.exit(1);
}

const bindingPath = path.join(nexusHome, "identities", agentId, "accounts.json");
fs.mkdirSync(path.dirname(bindingPath), { recursive: true });
let state = { agentId, byHarness: {}, version: 0 };
if (fs.existsSync(bindingPath)) {
  state = JSON.parse(fs.readFileSync(bindingPath, "utf8"));
}
if (state.byHarness[harness] && state.byHarness[harness] !== accountId && !replace) {
  process.stderr.write(
    JSON.stringify({
      error: {
        code: 409,
        message: "identity already has " + harness + " account attached (pass --replace to swap)",
      },
    }),
  );
  process.exit(1);
}
state.byHarness[harness] = accountId;
state.version += 1;
fs.writeFileSync(bindingPath, JSON.stringify(state, null, 2));
process.stdout.write(JSON.stringify(state) + "\\n");
`;
}

afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop()!;
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

describe("regression Gateway identities binary resolution via managed plugin registry", () => {
  it("resolves strictly through plugins/registry.json (ignores unregistered outside-registry binaries)", () => {
    const root = makeTempDir("nexus-t1811-order-");
    const nexusHome = path.join(root, "home");
    const releaseRuntime = path.join(root, "release", "runtime");
    const gatewayEntry = path.join(releaseRuntime, "gateway", "dist-gateway", "headless.mjs");
    fs.mkdirSync(path.dirname(gatewayEntry), { recursive: true });
    fs.writeFileSync(gatewayEntry, "// gateway entry\n");

    // 0) Nothing registered -> 503.
    expect(() =>
      resolveIdentitiesBinary(nexusHome, { entryHints: [gatewayEntry], env: {} }),
    ).toThrow(/No enabled plugin providing 'identities\.carrier'/);

    // 1) Unregistered outside-registry binaries in $NEXUS_HOME/bin or runtime/bin are refused.
    writeExecutableScript(
      path.join(nexusHome, "bin", "nexus-identities"),
      "#!/bin/sh\necho ok\n",
    );
    writeExecutableScript(
      path.join(releaseRuntime, "bin", "nexus-identities"),
      "#!/bin/sh\necho ok\n",
    );
    expect(() =>
      resolveIdentitiesBinary(nexusHome, { entryHints: [gatewayEntry], env: {} }),
    ).toThrow(/No enabled plugin providing 'identities\.carrier'/);

    // 2) Enabled plugin with id 'identities' but wrong/missing capability is REFUSED (no hardcoded ID fallback).
    const pluginBin = writeExecutableScript(
      path.join(nexusHome, "plugins", "identities", "bin", "nexus-identities"),
      "#!/bin/sh\necho plugin\n",
    );
    const sha256 = createHash("sha256").update(fs.readFileSync(pluginBin)).digest("hex");
    fs.writeFileSync(
      path.join(nexusHome, "plugins", "registry.json"),
      JSON.stringify({
        schemaVersion: 1,
        plugins: {
          identities: {
            id: "identities",
            state: "enabled",
            stateDir: "identities",
            installDir: path.join(nexusHome, "plugins", "identities"),
            manifest: {
              schemaVersion: 2,
              id: "identities",
              package: "@egregore/nexus-identities",
              version: "1.0.0",
              binary: "bin/nexus-identities",
              capabilities: ["identities.provider"],
              files: { "bin/nexus-identities": sha256 },
            },
          },
        },
      }),
    );
    expect(() =>
      resolveIdentitiesBinary(nexusHome, { entryHints: [gatewayEntry], env: {} }),
    ).toThrow(/No enabled plugin providing 'identities\.carrier'/);

    // 3) Enabled plugin declaring real capability 'identities.carrier' resolves with SHA-256 verification.
    const carrierBin = writeExecutableScript(
      path.join(nexusHome, "plugins", "custom-carrier", "bin", "carrier-bin"),
      "#!/bin/sh\necho carrier\n",
    );
    const carrierSha = createHash("sha256").update(fs.readFileSync(carrierBin)).digest("hex");
    fs.writeFileSync(
      path.join(nexusHome, "plugins", "registry.json"),
      JSON.stringify({
        schemaVersion: 1,
        plugins: {
          "custom-carrier": {
            id: "custom-carrier",
            state: "enabled",
            stateDir: "custom-carrier",
            installDir: path.join(nexusHome, "plugins", "custom-carrier"),
            manifest: {
              schemaVersion: 2,
              id: "custom-carrier",
              package: "@example/carrier",
              version: "1.0.0",
              binary: "bin/carrier-bin",
              capabilities: ["identities.carrier"],
              files: { "bin/carrier-bin": carrierSha },
            },
          },
        },
      }),
    );
    expect(
      resolveIdentitiesBinary(nexusHome, { entryHints: [gatewayEntry], env: {} }),
    ).toBe(fs.realpathSync(carrierBin));
  });

  it("refuses a group/world-writable registered plugin binary fail-closed", () => {
    const root = makeTempDir("nexus-t1811-perms-");
    const nexusHome = path.join(root, "home");
    const pluginBin = writeExecutableScript(
      path.join(nexusHome, "plugins", "identities", "bin", "nexus-identities"),
      "#!/bin/sh\necho unsafe\n",
      0o777,
    );
    const sha256 = createHash("sha256").update(fs.readFileSync(pluginBin)).digest("hex");
    fs.writeFileSync(
      path.join(nexusHome, "plugins", "registry.json"),
      JSON.stringify({
        schemaVersion: 1,
        plugins: {
          identities: {
            id: "identities",
            state: "enabled",
            installDir: path.join(nexusHome, "plugins", "identities"),
            manifest: {
              schemaVersion: 2,
              id: "identities",
              package: "@egregore/nexus-identities",
              version: "1.0.0",
              binary: "bin/nexus-identities",
              capabilities: ["identities.carrier"],
              files: { "bin/nexus-identities": sha256 },
            },
          },
        },
      }),
    );
    expect(() =>
      resolveIdentitiesBinary(nexusHome, { entryHints: [], env: {} }),
    ).toThrow(/group\/world-writable/);
  });

  it("attaches a second same-harness account via managed identities plugin and exposes provider cliSubcommand", async () => {
    const root = makeTempDir("nexus-t1811-attach-");
    const nexusHome = path.join(root, "home");
    const identitiesBin = writeExecutableScript(
      path.join(nexusHome, "plugins", "identities", "bin", "nexus-identities"),
      makeIdentitiesFixtureScript(),
    );
    const identitiesSha = createHash("sha256")
      .update(fs.readFileSync(identitiesBin))
      .digest("hex");

    fs.mkdirSync(path.join(nexusHome, "plugins"), { recursive: true, mode: 0o700 });
    fs.writeFileSync(
      path.join(nexusHome, "plugins", "registry.json"),
      JSON.stringify({
        schemaVersion: 1,
        plugins: {
          accounts: {
            id: "accounts",
            state: "enabled",
            installDir: path.join(nexusHome, "plugins", "accounts"),
            manifest: {
              schemaVersion: 1,
              id: "accounts",
              package: "@egregore/nexus-accounts",
              version: "1.0.0",
              cliSubcommand: "accounts",
              binary: "bin/nexus-accounts",
              capabilities: ["accounts.provider"],
            },
          },
          identities: {
            id: "identities",
            state: "enabled",
            installDir: path.join(nexusHome, "plugins", "identities"),
            manifest: {
              schemaVersion: 1,
              id: "identities",
              package: "@egregore/nexus-identities",
              version: "1.0.0",
              binary: "bin/nexus-identities",
              capabilities: ["identities.carrier"],
              files: { "bin/nexus-identities": identitiesSha },
            },
          },
        },
      }),
    );

    // Seed two same-harness accounts in the isolated home.
    fs.writeFileSync(
      path.join(nexusHome, "accounts-fixture.json"),
      JSON.stringify({
        acc_claude_primary: "claude",
        acc_claude_secondary: "claude",
      }),
    );

    const provider = createPluginAccountsProvider(nexusHome);
    expect(provider.getCliSubcommand?.()).toBe("accounts");

    // Attach first Claude account.
    const first = await provider.attachIdentityAccount("a_agent_1", "acc_claude_primary", false);
    expect(first).toEqual({
      agentId: "a_agent_1",
      byHarness: { claude: "acc_claude_primary" },
      version: 1,
    });

    // Attaching a second same-harness account with replace=true succeeds and persists.
    const second = await provider.attachIdentityAccount("a_agent_1", "acc_claude_secondary", true);
    expect(second).toEqual({
      agentId: "a_agent_1",
      byHarness: { claude: "acc_claude_secondary" },
      version: 2,
    });

    // Confirm persistence on disk in the isolated home.
    const persisted = JSON.parse(
      fs.readFileSync(
        path.join(nexusHome, "identities", "a_agent_1", "accounts.json"),
        "utf8",
      ),
    );
    expect(persisted).toEqual({
      agentId: "a_agent_1",
      byHarness: { claude: "acc_claude_secondary" },
      version: 2,
    });
  });
});

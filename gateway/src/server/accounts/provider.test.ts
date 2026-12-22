// @vitest-environment node
import { createHash } from "node:crypto";
import fs, { chmodSync, mkdtempSync, mkdirSync, rmSync, writeFileSync } from "node:fs";
import os, { tmpdir } from "node:os";
import path, { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import {
  createPluginAccountsProvider,
  resolveIdentitiesBinary,
} from "./provider";
import { GatewayError } from "@server/api/http";

function sha256(content: string): string {
  return createHash("sha256").update(content).digest("hex");
}

describe("identities plugin CLI error passthrough", () => {
  const homes: string[] = [];

  afterEach(() => {
    while (homes.length > 0) {
      const dir = homes.pop()!;
      rmSync(dir, { recursive: true, force: true });
    }
  });

  function setupMockIdentitiesHome(): string {
    const home = mkdtempSync(join(tmpdir(), "gw-identities-err-"));
    chmodSync(home, 0o700);
    homes.push(home);
    const pluginsDir = join(home, "plugins");
    const installDir = join(pluginsDir, "identities");
    const binDir = join(installDir, "bin");
    mkdirSync(binDir, { recursive: true, mode: 0o755 });
    chmodSync(pluginsDir, 0o755);
    chmodSync(installDir, 0o755);
    chmodSync(binDir, 0o755);

    const script = `#!${process.execPath}
const args = process.argv.slice(2);
const dashIdx = args.indexOf("--");
const pos = dashIdx === -1 ? args.slice(1) : args.slice(dashIdx + 1);
if (pos[0] === "a_s_MISSING") {
  console.log(JSON.stringify({ ok: false, error: "identity not found: a_s_MISSING" }));
  process.exit(1);
}
if (pos[0] === "a_s_CONFLICT") {
  console.log(JSON.stringify({ ok: false, error: "identity 'agt_01A' already has claude account 'acc_OLD' attached (pass --replace to swap)" }));
  process.exit(1);
}
if (pos[0] === "a_s_PLAIN_STDOUT") {
  console.log("plain failure reason on stdout");
  process.exit(1);
}
if (pos[0] === "a_s_LOCKED") {
  console.error("operator_key_unavailable");
  process.exit(1);
}
console.log(JSON.stringify({ agentId: pos[0], byHarness: { claude: pos[1] }, version: 1 }));
`;
    const binPath = join(binDir, "nexus-identities");
    writeFileSync(binPath, script, "utf8");
    chmodSync(binPath, 0o755);

    const registry = {
      schemaVersion: 1,
      plugins: {
        identities: {
          id: "identities",
          state: "enabled",
          stateDir: "identities",
          installDir,
          manifest: {
            schemaVersion: 2,
            id: "identities",
            package: "@egregore/nexus-identities",
            version: "0.3.1",
            binary: "bin/nexus-identities",
            capabilities: ["identities.carrier"],
            files: {
              "bin/nexus-identities": sha256(script),
            },
          },
        },
      },
    };
    writeFileSync(join(home, "plugins", "registry.json"), JSON.stringify(registry), "utf8");
    return home;
  }

  it("surfaces structured stdout JSON error message and 404/409/502/503 statuses instead of exit status 1", async () => {
    const home = setupMockIdentitiesHome();
    const provider = createPluginAccountsProvider(home);

    const missingErr = await provider
      .attachIdentityAccount("a_s_MISSING", "acc_01")
      .catch((e) => e);
    expect(missingErr).toBeInstanceOf(GatewayError);
    expect((missingErr as GatewayError).code).toBe(404);
    expect((missingErr as GatewayError).message).toBe("identity not found: a_s_MISSING");

    const conflictErr = await provider
      .attachIdentityAccount("a_s_CONFLICT", "acc_01")
      .catch((e) => e);
    expect(conflictErr).toBeInstanceOf(GatewayError);
    expect((conflictErr as GatewayError).code).toBe(409);
    expect((conflictErr as GatewayError).message).toContain("already has claude account");

    const plainErr = await provider
      .attachIdentityAccount("a_s_PLAIN_STDOUT", "acc_01")
      .catch((e) => e);
    expect(plainErr).toBeInstanceOf(GatewayError);
    expect((plainErr as GatewayError).code).toBe(502);
    expect((plainErr as GatewayError).message).toContain("plain failure reason on stdout");
    expect((plainErr as GatewayError).message).not.toContain("exit status 1");

    const lockedErr = await provider
      .attachIdentityAccount("a_s_LOCKED", "acc_01")
      .catch((e) => e);
    expect(lockedErr).toBeInstanceOf(GatewayError);
    expect((lockedErr as GatewayError).code).toBe(503);
    expect((lockedErr as GatewayError).message).toContain("operator_key_unavailable");

    const ok = await provider.attachIdentityAccount("agt_01OK", "acc_01");
    expect(ok).toEqual({ agentId: "agt_01OK", byHarness: { claude: "acc_01" }, version: 1 });
  });
});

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

describe("Gateway identities binary resolution via managed plugin registry", () => {
  it("resolves strictly through plugins/registry.json (ignores unregistered outside-registry binaries)", () => {
    const root = makeTempDir("nexus-identities-order-");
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
    const root = makeTempDir("nexus-identities-perms-");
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
    const root = makeTempDir("nexus-identities-attach-");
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

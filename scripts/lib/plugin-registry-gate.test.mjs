import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
  assertRegisteredPluginCapabilities,
  checkRegisteredPluginCapabilities,
  REQUIRED_REGISTRY_CAPABILITIES,
} from "./plugin-registry-gate.mjs";

function withTempHome(fn) {
  const dir = mkdtempSync(join(tmpdir(), "nexus-reg-gate-"));
  try {
    fn(dir);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

test("fails closed when registry.json is missing or only holds accounts", () => {
  withTempHome((home) => {
    const missingRes = checkRegisteredPluginCapabilities(home);
    assert.equal(missingRes.ok, false);
    assert.deepEqual(missingRes.missing, [...REQUIRED_REGISTRY_CAPABILITIES]);

    mkdirSync(join(home, "plugins"), { recursive: true });
    writeFileSync(
      join(home, "plugins", "registry.json"),
      JSON.stringify({
        schemaVersion: 1,
        plugins: {
          accounts: {
            id: "accounts",
            state: "enabled",
            stateDir: "accounts",
            manifest: { schemaVersion: 2, id: "accounts", capabilities: ["accounts.provider"] },
          },
        },
      }),
    );

    const accountsOnly = checkRegisteredPluginCapabilities(home);
    assert.equal(accountsOnly.ok, false);
    assert.deepEqual(accountsOnly.missing, ["identities.carrier", "mcp.hub"]);
    assert.throws(
      () => assertRegisteredPluginCapabilities(home),
      /missing enabled capabilities \[identities\.carrier, mcp\.hub\]/,
    );
  });
});

test("fails closed when capability is wrong, disabled, or stateDir is null", () => {
  withTempHome((home) => {
    mkdirSync(join(home, "plugins"), { recursive: true });
    writeFileSync(
      join(home, "plugins", "registry.json"),
      JSON.stringify({
        schemaVersion: 1,
        plugins: {
          carrier: {
            id: "carrier",
            state: "enabled",
            stateDir: "carrier",
            manifest: { schemaVersion: 2, id: "carrier", capabilities: ["identities.provider"] },
          },
          hub: {
            id: "hub",
            state: "enabled",
            stateDir: null,
            manifest: { schemaVersion: 2, id: "hub", stateDir: null, capabilities: ["mcp.hub"] },
          },
        },
      }),
    );

    const res = checkRegisteredPluginCapabilities(home);
    assert.equal(res.ok, false);
    assert.deepEqual(res.missing, ["identities.carrier", "mcp.hub"]);
  });
});

test("passes when identities.carrier and mcp.hub are enabled with valid stateDir", () => {
  withTempHome((home) => {
    mkdirSync(join(home, "plugins"), { recursive: true });
    writeFileSync(
      join(home, "plugins", "registry.json"),
      JSON.stringify({
        schemaVersion: 1,
        plugins: {
          carrier: {
            id: "carrier",
            state: "enabled",
            stateDir: "carrier",
            manifest: { schemaVersion: 2, id: "carrier", capabilities: ["identities.carrier"] },
          },
          hub: {
            id: "hub",
            state: "enabled",
            stateDir: "hub",
            manifest: { schemaVersion: 2, id: "hub", capabilities: ["mcp.hub"] },
          },
        },
      }),
    );

    const res = assertRegisteredPluginCapabilities(home);
    assert.equal(res.ok, true);
    assert.deepEqual(res.missing, []);
    assert.deepEqual(res.resolved, {
      "identities.carrier": "carrier",
      "mcp.hub": "hub",
    });
  });
});

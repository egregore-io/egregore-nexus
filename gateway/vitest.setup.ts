// Vitest + jsdom global setup.
// Brings in @testing-library/jest-dom matchers (toBeInTheDocument, etc.),
// guarantees the DOM is reset between tests, and keeps gateway tests detached
// from any live Nexus daemon/sqld environment inherited from the agent shell.
import "@testing-library/jest-dom/vitest";
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, afterEach, beforeEach } from "vitest";
import { cleanup } from "@testing-library/react";

type EnvSnapshot = Map<string, string>;

function snapshotNexusEnv(): EnvSnapshot {
  const snapshot: EnvSnapshot = new Map();
  for (const [key, value] of Object.entries(process.env)) {
    if (key.startsWith("NEXUS_") && value !== undefined) {
      snapshot.set(key, value);
    }
  }
  return snapshot;
}

function clearNexusEnv(): void {
  for (const key of Object.keys(process.env)) {
    if (key.startsWith("NEXUS_")) {
      delete process.env[key];
    }
  }
}

function restoreNexusEnv(snapshot: EnvSnapshot): void {
  clearNexusEnv();
  for (const [key, value] of snapshot.entries()) {
    process.env[key] = value;
  }
}

const inheritedNexusEnv = snapshotNexusEnv();
clearNexusEnv();

// Tests must never observe or mutate the operator's live ~/.nexus. Anything that
// resolves NEXUS_HOME or NEXUS_GATEWAY_DB (daemon push manifest, gateway discovery,
// canonical gateway.db, …) gets an empty per-worker sandbox.
const vitestNexusHome = mkdtempSync(join(tmpdir(), "nexus-vitest-home-"));
process.env.NEXUS_HOME = vitestNexusHome;
process.env.NEXUS_GATEWAY_DB = `file:${join(vitestNexusHome, "gateway.db")}`;
// Preserve explicit fixture tool paths while leaving daemon paths and identities isolated.
for (const key of ["NEXUS_TEST_UV", "NEXUS_TEST_PYTHON"]) {
  const value = inheritedNexusEnv.get(key);
  if (value !== undefined) process.env[key] = value;
}
const testNexusEnv = snapshotNexusEnv();

beforeEach(() => {
  restoreNexusEnv(testNexusEnv);
});

afterEach(() => {
  cleanup();
  restoreNexusEnv(testNexusEnv);
});

afterAll(() => {
  restoreNexusEnv(inheritedNexusEnv);
});

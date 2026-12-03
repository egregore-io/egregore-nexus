import { homedir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { gatewayStoreConfig } from "../server/store/config";

function nexusEnvKeys(): string[] {
  return Object.keys(process.env)
    .filter((key) => key.startsWith("NEXUS_"))
    .sort();
}

describe.sequential("gateway Vitest Nexus env isolation", () => {
  it("scrubs inherited Nexus env while isolating NEXUS_HOME and NEXUS_GATEWAY_DB in the sandbox", () => {
    expect(process.env.NEXUS_HOME).toMatch(/nexus-vitest-home-/);
    expect(process.env.NEXUS_GATEWAY_DB).toBe(
      `file:${join(process.env.NEXUS_HOME!, "gateway.db")}`,
    );
    expect(process.env.NEXUS_DB_URL).toBeUndefined();
    expect(process.env.NEXUS_DB_READ_TOKEN).toBeUndefined();
    expect(process.env.NEXUS_DB_WRITE_TOKEN).toBeUndefined();
    expect(process.env.NEXUS_CLIENT_KEY).toBeUndefined();
    expect(nexusEnvKeys()).toEqual(["NEXUS_GATEWAY_DB", "NEXUS_HOME"]);
    expect(gatewayStoreConfig().url).toBe(process.env.NEXUS_GATEWAY_DB);
    expect(gatewayStoreConfig().url).not.toBe(`file:${join(homedir(), ".nexus", "gateway.db")}`);
  });

  it("still isolates gatewayStoreConfig inside NEXUS_HOME when NEXUS_GATEWAY_DB is deleted", () => {
    delete process.env.NEXUS_GATEWAY_DB;
    expect(gatewayStoreConfig().url).toBe(`file:${join(process.env.NEXUS_HOME!, "gateway.db")}`);
  });

  it("allows a test to set Nexus env explicitly", () => {
    process.env.NEXUS_DB_URL = "http://127.0.0.1:4141";
    process.env.NEXUS_CLIENT_KEY = "test-client-key";

    expect(process.env.NEXUS_DB_URL).toBe("http://127.0.0.1:4141");
    expect(process.env.NEXUS_CLIENT_KEY).toBe("test-client-key");
  });

  it("restores the clean Nexus env baseline before the next test", () => {
    expect(process.env.NEXUS_HOME).toMatch(/nexus-vitest-home-/);
    expect(process.env.NEXUS_GATEWAY_DB).toBe(
      `file:${join(process.env.NEXUS_HOME!, "gateway.db")}`,
    );
    expect(process.env.NEXUS_DB_URL).toBeUndefined();
    expect(process.env.NEXUS_CLIENT_KEY).toBeUndefined();
    expect(nexusEnvKeys()).toEqual(["NEXUS_GATEWAY_DB", "NEXUS_HOME"]);
  });
});

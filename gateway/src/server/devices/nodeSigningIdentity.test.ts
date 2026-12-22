import { readFileSync, statSync } from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { inspect } from "node:util";

import { afterEach, describe, expect, it } from "vitest";

import {
  computeSpkiFingerprint,
  loadOrCreateNodeSigningIdentity,
  NODE_SIGNING_KEY_FILENAME,
  NodeSigningIdentityError,
  rotateNodeSigningIdentity,
  verifyNodeStatement,
} from "../peer/nodeIdentity";

const tempDirs: string[] = [];

afterEach(async () => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop()!;
    await rm(dir, { recursive: true, force: true });
  }
});

async function makeTempHome(): Promise<string> {
  const dir = await mkdtemp(join(tmpdir(), "nexus-node-signing-"));
  tempDirs.push(dir);
  return dir;
}

describe("nodeSigningIdentity", () => {
  it("persists an Ed25519 signing identity with 0600 permissions and stable fingerprint across reloads", async () => {
    const home = await makeTempHome();
    const readMachineId = () => "node-signing-machine-id-0123456789abcdef";

    const first = loadOrCreateNodeSigningIdentity({
      nexusHome: home,
      readMachineId,
      now: () => 1_000,
    });
    expect(first.keyEpoch).toBe(1);
    expect(first.fingerprint).toMatch(/^[0-9a-f]{64}$/);
    expect(computeSpkiFingerprint(first.publicKeySpkiB64)).toBe(first.fingerprint);

    const keyFile = join(home, NODE_SIGNING_KEY_FILENAME);
    if (process.platform !== "win32") {
      expect(statSync(keyFile).mode & 0o777).toBe(0o600);
    }

    const reloaded = loadOrCreateNodeSigningIdentity({
      nexusHome: home,
      readMachineId,
    });
    expect(reloaded.nodeId).toBe(first.nodeId);
    expect(reloaded.keyEpoch).toBe(1);
    expect(reloaded.publicKeySpkiB64).toBe(first.publicKeySpkiB64);
    expect(reloaded.fingerprint).toBe(first.fingerprint);
  });

  it("signs statements deterministically and rejects tampered payloads or foreign public keys", async () => {
    const home = await makeTempHome();
    const otherHome = await makeTempHome();

    const identity = loadOrCreateNodeSigningIdentity({
      nexusHome: home,
      readMachineId: () => "node-a-machine-id-0123456789abcdef",
    });
    const other = loadOrCreateNodeSigningIdentity({
      nexusHome: otherHome,
      readMachineId: () => "node-b-machine-id-fedcba9876543210",
    });

    const statement = `nexus-node-statement-v1|${identity.nodeId}|${identity.keyEpoch}|test`;
    const signature = identity.signNodeStatement(statement);

    expect(identity.verifyNodeStatement(statement, signature)).toBe(true);
    expect(verifyNodeStatement(statement, signature, identity.publicKeySpkiB64)).toBe(true);
    expect(verifyNodeStatement(`${statement}|tampered`, signature, identity.publicKeySpkiB64)).toBe(false);
    expect(verifyNodeStatement(statement, signature, other.publicKeySpkiB64)).toBe(false);
    expect(verifyNodeStatement(statement, "invalid-signature", identity.publicKeySpkiB64)).toBe(false);
  });

  it("increments keyEpoch and changes key/fingerprint on rotation", async () => {
    const home = await makeTempHome();
    const readMachineId = () => "node-rotate-machine-id-0123456789abcdef";

    const initialIdentity = loadOrCreateNodeSigningIdentity({ nexusHome: home, readMachineId, now: () => 100 });
    const rotatedIdentity = rotateNodeSigningIdentity({ nexusHome: home, readMachineId, now: () => 200 });
    const reloaded = loadOrCreateNodeSigningIdentity({ nexusHome: home, readMachineId });

    expect(initialIdentity.keyEpoch).toBe(1);
    expect(rotatedIdentity.keyEpoch).toBe(2);
    expect(rotatedIdentity.nodeId).toBe(initialIdentity.nodeId);
    expect(rotatedIdentity.publicKeySpkiB64).not.toBe(initialIdentity.publicKeySpkiB64);
    expect(rotatedIdentity.fingerprint).not.toBe(initialIdentity.fingerprint);
    expect(reloaded.keyEpoch).toBe(2);
    expect(reloaded.fingerprint).toBe(rotatedIdentity.fingerprint);
  });

  it("never exposes private key material on the returned identity handle", async () => {
    const home = await makeTempHome();
    const identity = loadOrCreateNodeSigningIdentity({
      nexusHome: home,
      readMachineId: () => "node-noleak-machine-id-0123456789abcdef",
    });

    const rawRecord = JSON.parse(
      readFileSync(join(home, NODE_SIGNING_KEY_FILENAME), "utf8"),
    ) as { privateKeyPkcs8B64: string };
    expect(rawRecord.privateKeyPkcs8B64.length).toBeGreaterThan(20);

    const serialized = JSON.stringify(identity);
    const inspected = inspect(identity, { depth: 5, showHidden: true });
    expect(serialized).not.toContain(rawRecord.privateKeyPkcs8B64);
    expect(serialized).not.toContain("privateKey");
    expect(inspected).not.toContain(rawRecord.privateKeyPkcs8B64);
    expect(Object.keys(identity)).not.toContain("privateKeyPkcs8B64");
  });

  it("fails closed when persisted key file belongs to a different nodeId", async () => {
    const home = await makeTempHome();
    loadOrCreateNodeSigningIdentity({
      nexusHome: home,
      readMachineId: () => "original-host-machine-id-0123456789",
    });

    expect(() =>
      loadOrCreateNodeSigningIdentity({
        nexusHome: home,
        readMachineId: () => "cloned-host-machine-id-9999999999",
      }),
    ).toThrow(NodeSigningIdentityError);

    try {
      loadOrCreateNodeSigningIdentity({
        nexusHome: home,
        readMachineId: () => "cloned-host-machine-id-9999999999",
      });
    } catch (error) {
      expect(error).toBeInstanceOf(NodeSigningIdentityError);
      expect((error as NodeSigningIdentityError).code).toBe("node_signing_identity_mismatch");
    }
  });
});

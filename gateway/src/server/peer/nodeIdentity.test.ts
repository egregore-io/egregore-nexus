// @vitest-environment node
import { mkdtemp, rm } from "node:fs/promises";
import { applyGatewayDurableTestSchema } from "@server/store/tests/durableTestSchema";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

import { describe, expect, it } from "vitest";

import { handle } from "@server/api/router";
import { GatewayChangeBus } from "@server/store/changeBus";
import { createGatewayStore } from "@server/store/client";
import { Kind, Tier } from "@shared/types";
import { PeerLinkManager } from "./manager";
import {
  canonicalizeMachineId,
  deriveLocalNodeId,
  deriveNodeIdFromLinuxFiles,
  deriveNodeIdFromMachineId,
  LINUX_MACHINE_ID_PATHS,
  NEXUS_NODE_ID_NAMESPACE,
  NodeIdentityUnavailableError,
  parseMacOsIoPlatformUuid,
  parseWindowsMachineGuid,
} from "./nodeIdentity";
import { PEER_NODE_UUID_REGEX } from "./protocol";

const adminCaller = {
  id: "local:default:local-operator",
  name: "owner",
  project: "default",
  kind: Kind.Human,
  tier: Tier.Admin,
  scopes: ["admin:*", "message:read", "message:send", "agent:read"],
  sessionId: "local-operator",
  runtimeId: "local-operator",
};

describe("nodeIdentity (OS-derived UUIDv5)", () => {
  it("pins the fixed Nexus UUIDv5 namespace and cross-language parity vector", () => {
    expect(NEXUS_NODE_ID_NAMESPACE).toBe("74b636d3-9bbe-587f-8484-5d5ff381b070");

    const derived = deriveNodeIdFromMachineId("test-machine-id-0123456789abcdef");
    expect(derived).toBe("9e84c36b-1e22-5da4-bf86-128e47ff9edf");
    expect(derived).toMatch(PEER_NODE_UUID_REGEX);

    // Whitespace, uppercase, and trailing NUL canonicalize identically to Rust.
    expect(deriveNodeIdFromMachineId("  TEST-MACHINE-ID-0123456789ABCDEF \n\0")).toBe(derived);
    expect(deriveNodeIdFromMachineId("test-machine-id-fedcba9876543210")).not.toBe(derived);
  });

  it("rejects empty, short, and known cloned/container/placeholder machine IDs", () => {
    const invalid = [
      "",
      "   \n\t  ",
      "short7",
      "00000000000000000000000000000000",
      "00000000-0000-0000-0000-000000000000",
      "ffffffffffffffffffffffffffffffff",
      "FFFFFFFF-FFFF-FFFF-FFFF-FFFFFFFFFFFF",
      "uninitialized",
      "uninitialized\n",
      "default",
      "unknown",
      "none",
      "localhost",
      "To Be Filled By O.E.M.",
      "Not Specified",
      "Not Set",
      "abc\0def123456",
    ];
    for (const raw of invalid) {
      expect(canonicalizeMachineId(raw)).toBeUndefined();
      expect(() => deriveNodeIdFromMachineId(raw)).toThrow(NodeIdentityUnavailableError);
    }
  });

  it("linux fallback prefers /etc/machine-id, then dbus, then DMI product_uuid, and fails closed naming missing sources", () => {
    const files = new Map<string, string>([
      ["/etc/machine-id", "uninitialized\n"],
      ["/sys/class/dmi/id/product_uuid", "11223344-5566-7788-99AA-BBCCDDEEFF00\n"],
    ]);
    const readFake = (path: string): string => {
      const val = files.get(path);
      if (val === undefined) {
        const err = new Error(`ENOENT: no such file or directory, open '${path}'`);
        throw err;
      }
      return val;
    };

    // 1. Falls back to DMI product_uuid when /etc/machine-id is uninitialized and dbus missing.
    expect(deriveNodeIdFromLinuxFiles(LINUX_MACHINE_ID_PATHS, readFake)).toBe(
      deriveNodeIdFromMachineId("11223344-5566-7788-99aa-bbccddeeff00"),
    );

    // 2. Valid dbus machine-id takes precedence over DMI product_uuid.
    files.set("/var/lib/dbus/machine-id", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n");
    expect(deriveNodeIdFromLinuxFiles(LINUX_MACHINE_ID_PATHS, readFake)).toBe(
      deriveNodeIdFromMachineId("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
    );

    // 3. Valid /etc/machine-id takes precedence over all later sources.
    files.set("/etc/machine-id", "test-machine-id-0123456789abcdef\n");
    expect(deriveNodeIdFromLinuxFiles(LINUX_MACHINE_ID_PATHS, readFake)).toBe(
      "9e84c36b-1e22-5da4-bf86-128e47ff9edf",
    );

    // 4. All sources missing/invalid -> fails closed and names every checked Linux path.
    files.set("/etc/machine-id", "00000000000000000000000000000000\n");
    files.delete("/var/lib/dbus/machine-id");
    files.set("/sys/class/dmi/id/product_uuid", "ffffffff-ffff-ffff-ffff-ffffffffffff\n");

    let caught: unknown;
    try {
      deriveNodeIdFromLinuxFiles(LINUX_MACHINE_ID_PATHS, readFake);
    } catch (error) {
      caught = error;
    }
    expect(caught).toBeInstanceOf(NodeIdentityUnavailableError);
    const msg = (caught as Error).message;
    for (const path of LINUX_MACHINE_ID_PATHS) {
      expect(msg).toContain(path);
    }
  });

  it("derives node ID on macOS (IOPlatformUUID) and Windows (MachineGuid) and fails closed when missing", () => {
    const ioregOut = `
+-o Root  <class IORegistryEntry, id 0x100000100, retain 25>
  {
    "IOPlatformUUID" = "A1B2C3D4-E5F6-4789-ABCD-0123456789EF"
  }
`;
    expect(parseMacOsIoPlatformUuid(ioregOut)).toBe("A1B2C3D4-E5F6-4789-ABCD-0123456789EF");
    expect(
      deriveLocalNodeId({
        platform: "darwin",
        execCommand: () => ioregOut,
      }),
    ).toBe(deriveNodeIdFromMachineId("A1B2C3D4-E5F6-4789-ABCD-0123456789EF"));

    expect(() =>
      deriveLocalNodeId({
        platform: "darwin",
        execCommand: () => "no platform uuid here",
      }),
    ).toThrow(/IOPlatformUUID/);

    const regOut =
      "\r\nHKEY_LOCAL_MACHINE\\SOFTWARE\\Microsoft\\Cryptography\r\n    MachineGuid    REG_SZ    12345678-90ab-cdef-1234-567890abcdef\r\n";
    expect(parseWindowsMachineGuid(regOut)).toBe("12345678-90ab-cdef-1234-567890abcdef");
    expect(
      deriveLocalNodeId({
        platform: "win32",
        execCommand: () => regOut,
      }),
    ).toBe(deriveNodeIdFromMachineId("12345678-90ab-cdef-1234-567890abcdef"));

    expect(() =>
      deriveLocalNodeId({
        platform: "win32",
        execCommand: () => {
          throw new Error("reg query failed");
        },
      }),
    ).toThrow(/MachineGuid/);
  });

  it("does not crash PeerLinkManager startup when machine ID is unavailable, and fails closed on linking endpoints", async () => {
    const folder = await mkdtemp(join(tmpdir(), "nexus-missing-machine-id-"));
    const db = await createGatewayStore({ url: pathToFileURL(join(folder, "peer.sqlite")).href });
    await applyGatewayDurableTestSchema(db);
    const manager = new PeerLinkManager({
      db: () => db,
      localNodeName: "desk",
      nexusHome: folder,
      machineIdReader: () => {
        throw new NodeIdentityUnavailableError(
          "cannot derive node ID on Linux: no valid machine identity found (checked /etc/machine-id: ENOENT)",
        );
      },
      changeBus: new GatewayChangeBus(),
    });

    try {
      // Gateway startup / PeerLinkManager.start() must not crash non-linking operations.
      await manager.start();

      // GET /api/v1/links still responds without crashing and surfaces nodeIdError.
      const linksRes = await handle(
        {
          method: "GET",
          path: "/api/v1/links",
          query: {},
          headers: {},
          caller: adminCaller,
        },
        {
          db: async () => {
            throw new Error("ReadDb must not be called");
          },
          canonicalDb: () => db,
          peerLinks: () => manager,
        },
      );
      expect(linksRes.status).toBe(200);
      expect(linksRes.body).toMatchObject({
        node: "desk",
        links: [],
      });
      expect((linksRes.body as { nodeId?: unknown }).nodeId).toBeUndefined();
      expect((linksRes.body as { nodeIdError?: string }).nodeIdError).toContain("/etc/machine-id");

      // Linking operations fail closed with 503 node_identity_unavailable naming the missing source.
      await expect(manager.createInboundLink("box2")).rejects.toMatchObject({
        code: "node_identity_unavailable",
        status: 503,
      });
      await expect(
        manager.addOutboundLink("box2", "http://127.0.0.1:4100", "nxlink_secret_token_123456"),
      ).rejects.toMatchObject({
        code: "node_identity_unavailable",
        status: 503,
      });
      await expect(manager.createInvite({ node: "box2" })).rejects.toMatchObject({
        code: "node_identity_unavailable",
        status: 503,
      });
      await expect(
        manager.acceptInvite({
          node: "box2",
          url: "http://127.0.0.1:4100",
          token: "nxlink_secret_token_123456",
        }),
      ).rejects.toMatchObject({
        code: "node_identity_unavailable",
        status: 503,
      });

      const inviteHttpRes = await handle(
        {
          method: "POST",
          path: "/api/v1/links/invites",
          query: {},
          headers: {},
          caller: adminCaller,
          body: { node: "box2" },
        },
        {
          db: async () => {
            throw new Error("ReadDb must not be called");
          },
          canonicalDb: () => db,
          peerLinks: () => manager,
        },
      );
      expect(inviteHttpRes.status).toBe(503);
      expect(inviteHttpRes.body).toMatchObject({
        error: {
          code: "node_identity_unavailable",
        },
      });
      expect(JSON.stringify(inviteHttpRes.body)).toContain("/etc/machine-id");
    } finally {
      await manager.stop();
      db.close();
      await rm(folder, { recursive: true, force: true });
    }
  });
});

import { createPublicKey, verify as nodeVerify } from "node:crypto";
import { afterEach, describe, expect, it, vi } from "vitest";

import {
  claimDeviceEnrollment,
  clearSavedOwnerDevice,
  forgetSavedOwnerDevice,
  formatDeviceScopeBadge,
  hasDeviceScope,
  loadSavedOwnerDevice,
  OWNER_DEVICE_STORAGE_KEY,
  parsePairingInput,
  pollEnrollmentStatus,
  saveOwnerDevice,
  signInRegisteredDevice,
  type DeviceKeyStore,
} from "./deviceAuth";
import { canonicalDeviceAuthPayload, canonicalEnrollmentProofPayload } from "@server/devices/crypto";

function makeMemoryKeyStore(): DeviceKeyStore & { map: Map<string, CryptoKeyPair> } {
  const map = new Map<string, CryptoKeyPair>();
  return {
    map,
    async put(keyId, pair) {
      map.set(keyId, pair);
    },
    async get(keyId) {
      return map.get(keyId) ?? null;
    },
    async delete(keyId) {
      map.delete(keyId);
    },
  };
}

describe("deviceAuth", () => {
  afterEach(() => {
    clearSavedOwnerDevice();
    vi.unstubAllGlobals();
  });

  it("parses raw pairing codes and QR JSON payloads", () => {
    expect(parsePairingInput("  nx_pair_abc123  ")).toEqual({
      pairingCode: "nx_pair_abc123",
    });

    const parsed = parsePairingInput(
      JSON.stringify({
        pairingCode: "nx_pair_json_1",
        nodeId: "node-123",
        keyEpoch: 2,
        confirmationCode: "123-456",
        publicUrl: "https://node.example.com",
      }),
    );
    expect(parsed).toEqual({
      pairingCode: "nx_pair_json_1",
      nodeId: "node-123",
      keyEpoch: 2,
      confirmationCode: "123-456",
      publicUrl: "https://node.example.com",
    });

    expect(() => parsePairingInput("   ")).toThrow(/pairing code/i);
    expect(() => parsePairingInput("{bad")).toThrow(/Invalid QR JSON/i);
    expect(() => parsePairingInput("{}")).toThrow(/missing pairingCode/i);
  });

  it("stores only non-secret metadata in localStorage and deletes keys on forget", async () => {
    const keyStore = makeMemoryKeyStore();
    const pair = (await crypto.subtle.generateKey(
      { name: "Ed25519" },
      false,
      ["sign", "verify"],
    )) as CryptoKeyPair;
    await keyStore.put("pending:k1", pair);

    saveOwnerDevice({
      deviceId: "dev_1",
      label: "Chrome on Linux",
      deviceKind: "browser",
      authKind: "ed25519",
      nodeId: "node-1",
      keyEpoch: 1,
      publicKeyFingerprint: "abcd".repeat(16),
      localKeyId: "pending:k1",
      // @ts-expect-error verify extra secret fields are stripped
      token: "nx_dev_should_never_persist",
    });

    const raw = window.localStorage.getItem(OWNER_DEVICE_STORAGE_KEY)!;
    expect(raw).not.toContain("nx_dev_should_never_persist");
    expect(loadSavedOwnerDevice()).toEqual({
      deviceId: "dev_1",
      label: "Chrome on Linux",
      deviceKind: "browser",
      authKind: "ed25519",
      nodeId: "node-1",
      keyEpoch: 1,
      publicKeyFingerprint: "abcd".repeat(16),
      localKeyId: "pending:k1",
    });

    await forgetSavedOwnerDevice(keyStore);
    expect(loadSavedOwnerDevice()).toBeNull();
    expect(keyStore.map.size).toBe(0);
  });

  it("claims enrollment using WebCrypto Ed25519 and signs canonical enroll + auth challenges", async () => {
    const keyStore = makeMemoryKeyStore();
    let capturedClaimBody: Record<string, unknown> | undefined;
    let capturedVerifyBody: Record<string, unknown> | undefined;

    const fakeFetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (url === "/api/v1/device-auth/info") {
        return Response.json({
          nodeId: "node-xyz",
          keyEpoch: 3,
          remoteAccessEnabled: true,
        });
      }
      if (url === "/api/v1/device-auth/enroll/claim") {
        capturedClaimBody = JSON.parse(String(init?.body)) as Record<string, unknown>;
        return Response.json(
          {
            status: "pending_approval",
            enrollmentId: "denr_1",
            confirmationCode: "482-915",
            expiresAt: 1_800_000_000_000,
          },
          { status: 202 },
        );
      }
      if (url === "/api/v1/device-auth/enroll/status") {
        return Response.json({
          status: "approved",
          enrollmentId: "denr_1",
          expiresAt: 1_800_000_000_000,
          deviceId: "dev_42",
          keyEpoch: 3,
          nodeId: "node-xyz",
        });
      }
      if (url === "/api/v1/device-auth/challenge") {
        return Response.json({
          challengeId: "dchg_1",
          challengeB64: "random-challenge-b64url",
          deviceId: "dev_42",
          nodeId: "node-xyz",
          keyEpoch: 3,
          expiresAt: 1_800_000_120_000,
        });
      }
      if (url === "/api/v1/device-auth/verify") {
        capturedVerifyBody = JSON.parse(String(init?.body)) as Record<string, unknown>;
        return Response.json({
          sessionId: "dvs_1",
          deviceId: "dev_42",
          keyEpoch: 3,
          policyRevision: 1,
          expiresAt: 1_800_010_000_000,
          scopes: ["read"],
        });
      }
      throw new Error(`Unexpected URL: ${url}`);
    }) as unknown as typeof fetch;

    const claimed = await claimDeviceEnrollment({
      pairingInput: "nx_pair_manual_code",
      label: "Work Laptop",
      keyStore,
      fetchImpl: fakeFetch,
    });

    expect(claimed.nodeId).toBe("node-xyz");
    expect(claimed.authKind).toBe("ed25519");
    expect(claimed.confirmationCode).toBe("482-915");
    expect(capturedClaimBody?.authKind).toBe("ed25519");

    // Verify the Ed25519 proof signature against node:crypto using the canonical payload.
    const spkiB64 = String(capturedClaimBody!.publicKeySpkiB64);
    const pubKeyObj = createPublicKey({
      key: Buffer.from(spkiB64, "base64"),
      format: "der",
      type: "spki",
    });
    const enrollPayload = canonicalEnrollmentProofPayload({
      nodeId: "node-xyz",
      enrollmentCode: "nx_pair_manual_code",
      publicKeyFingerprint: claimed.publicKeyFingerprint,
    });
    const enrollSigValid = nodeVerify(
      null,
      enrollPayload,
      pubKeyObj,
      Buffer.from(String(capturedClaimBody!.proofSignatureB64), "base64url"),
    );
    expect(enrollSigValid).toBe(true);

    const status = await pollEnrollmentStatus({
      enrollmentId: claimed.enrollmentId,
      publicKeyFingerprint: claimed.publicKeyFingerprint,
      fetchImpl: fakeFetch,
    });
    expect(status.status).toBe("approved");
    if (status.status === "approved") {
      saveOwnerDevice({
        deviceId: status.deviceId!,
        label: claimed.label,
        deviceKind: claimed.deviceKind,
        authKind: claimed.authKind,
        nodeId: status.nodeId!,
        keyEpoch: status.keyEpoch!,
        publicKeyFingerprint: claimed.publicKeyFingerprint,
        localKeyId: claimed.localKeyId,
      });
    }

    const verified = await signInRegisteredDevice("dev_42", {
      keyStore,
      fetchImpl: fakeFetch,
    });
    expect(verified.deviceId).toBe("dev_42");
    expect(verified.scopes).toEqual(["read"]);

    const authPayload = canonicalDeviceAuthPayload({
      nodeId: "node-xyz",
      deviceId: "dev_42",
      keyEpoch: 3,
      challengeB64: "random-challenge-b64url",
    });
    const authSigValid = nodeVerify(
      null,
      authPayload,
      pubKeyObj,
      Buffer.from(String(capturedVerifyBody!.signatureB64), "base64url"),
    );
    expect(authSigValid).toBe(true);
  });

  it("refuses enrollment claim when /device-auth/info reports remoteAccessEnabled=false", async () => {
    const keyStore = makeMemoryKeyStore();
    const fakeFetch = vi.fn(async () =>
      Response.json({
        nodeId: "node-off",
        keyEpoch: 1,
        remoteAccessEnabled: false,
      }),
    ) as unknown as typeof fetch;

    await expect(
      claimDeviceEnrollment({
        pairingInput: "nx_pair_off",
        label: "Browser",
        keyStore,
        fetchImpl: fakeFetch,
      }),
    ).rejects.toThrow(/Remote access is disabled/i);
  });

  it("computes device scope checks and badges accurately", () => {
    expect(hasDeviceScope(null, "read")).toBe(false);
    expect(
      hasDeviceScope(
        {
          devicePrincipal: undefined,
        },
        "operate",
      ),
    ).toBe(true);
    expect(
      hasDeviceScope(
        {
          devicePrincipal: {
            deviceId: "d1",
            sessionId: "s1",
            keyEpoch: 1,
            policyRevision: 1,
            scopes: ["read"],
          },
        },
        "message",
      ),
    ).toBe(false);
    expect(formatDeviceScopeBadge(["read"])).toBe("Read-only");
    expect(formatDeviceScopeBadge(["read", "message"])).toBe("Message");
    expect(formatDeviceScopeBadge(["read", "message", "operate"])).toBe("Operate");
  });
});

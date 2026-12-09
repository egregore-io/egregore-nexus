import { createPublicKey, generateKeyPairSync, sign as nodeSign, verify as nodeVerify } from "node:crypto";
import { afterEach, describe, expect, it, vi } from "vitest";

import {
  claimDeviceEnrollment,
  clearSavedOwnerDevice,
  forgetSavedOwnerDevice,
  formatDeviceAuthErrorMessage,
  formatDeviceScopeBadge,
  hasDeviceScope,
  isBrowserWebAuthnSupported,
  loadSavedOwnerDevice,
  OWNER_DEVICE_STORAGE_KEY,
  parsePairingInput,
  pollEnrollmentStatus,
  saveOwnerDevice,
  signInRegisteredDevice,
  type DeviceKeyStore,
} from "./deviceAuth";
import {
  canonicalEnrollmentProofPayload,
  sha256Base64Url,
  sha256Buffer,
  verifyWebAuthnAssertion,
} from "@server/devices/crypto";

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

function installMockWebAuthn(origin = "https://node.example.com", flags = 0x05, signCount = 1) {
  const { publicKey, privateKey } = generateKeyPairSync("ec", { namedCurve: "prime256v1" });
  const spkiDer = publicKey.export({ format: "der", type: "spki" }) as Buffer;
  const rawId = Buffer.from("cred_raw_id_1234", "utf8");
  const createCalls: unknown[] = [];
  const getCalls: unknown[] = [];

  Object.defineProperty(window, "isSecureContext", {
    configurable: true,
    value: true,
  });
  vi.stubGlobal("PublicKeyCredential", function PublicKeyCredential() {});
  Object.defineProperty(navigator, "credentials", {
    configurable: true,
    value: {
      create: vi.fn(async (opts: unknown) => {
        createCalls.push(opts);
        return {
          rawId: rawId.buffer.slice(rawId.byteOffset, rawId.byteOffset + rawId.byteLength),
          response: {
            getPublicKey: () =>
              spkiDer.buffer.slice(spkiDer.byteOffset, spkiDer.byteOffset + spkiDer.byteLength),
          },
        };
      }),
      get: vi.fn(async (opts: { publicKey: { challenge: ArrayBuffer; rpId?: string } }) => {
        getCalls.push(opts);
        const rpId = opts.publicKey.rpId || window.location.hostname || "localhost";
        const authData = Buffer.alloc(37);
        sha256Buffer(rpId).copy(authData, 0);
        authData[32] = flags;
        authData.writeUInt32BE(signCount, 33);
        const challengeB64 = Buffer.from(opts.publicKey.challenge).toString("base64url");
        const clientDataJSON = Buffer.from(
          JSON.stringify({
            type: "webauthn.get",
            challenge: challengeB64,
            origin: window.location.origin === "null" ? origin : window.location.origin,
            crossOrigin: false,
          }),
          "utf8",
        );
        const signed = Buffer.concat([authData, sha256Buffer(clientDataJSON)]);
        const signature = nodeSign("sha256", signed, privateKey);
        return {
          rawId: rawId.buffer.slice(rawId.byteOffset, rawId.byteOffset + rawId.byteLength),
          response: {
            authenticatorData: authData.buffer.slice(authData.byteOffset, authData.byteOffset + authData.byteLength),
            clientDataJSON: clientDataJSON.buffer.slice(clientDataJSON.byteOffset, clientDataJSON.byteOffset + clientDataJSON.byteLength),
            signature: signature.buffer.slice(signature.byteOffset, signature.byteOffset + signature.byteLength),
          },
        };
      }),
    },
  });

  return { spkiDer, createCalls, getCalls };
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

  it("claims enrollment using mandatory WebAuthn (UV=required) and signs enroll + auth challenges without Ed25519 fallback", async () => {
    const mockWa = installMockWebAuthn();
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
          challengeB64: Buffer.from("random-challenge-32bytes-padding!").toString("base64url"),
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
      fetchImpl: fakeFetch,
    });

    expect(claimed.nodeId).toBe("node-xyz");
    expect(claimed.authKind).toBe("webauthn_es256");
    expect(claimed.confirmationCode).toBe("482-915");
    expect(capturedClaimBody?.authKind).toBe("webauthn_es256");
    expect(capturedClaimBody?.deviceKind).toBe("browser");

    // Verify userVerification: "required" and residentKey: "preferred" without restricting authenticatorAttachment
    // so both platform/synced phone passkeys and cross-device/security keys work cleanly.
    expect(mockWa.createCalls[0]).toMatchObject({
      publicKey: {
        authenticatorSelection: {
          residentKey: "preferred",
          userVerification: "required",
        },
      },
    });
    expect(
      (mockWa.createCalls[0] as { publicKey: { authenticatorSelection: Record<string, unknown> } })
        .publicKey.authenticatorSelection.authenticatorAttachment,
    ).toBeUndefined();
    expect(mockWa.getCalls[0]).toMatchObject({
      publicKey: { userVerification: "required" },
    });

    const spkiB64 = String(capturedClaimBody!.publicKeySpkiB64);
    const enrollPayload = canonicalEnrollmentProofPayload({
      nodeId: "node-xyz",
      enrollmentCode: "nx_pair_manual_code",
      publicKeyFingerprint: claimed.publicKeyFingerprint,
    });
    const enrollCheck = verifyWebAuthnAssertion({
      publicKeySpkiB64: spkiB64,
      expectedChallengeB64: sha256Base64Url(enrollPayload),
      allowedOrigins: [window.location.origin],
      assertion: capturedClaimBody!.proofAssertion as never,
    });
    expect(enrollCheck.ok).toBe(true);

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
        credentialId: claimed.credentialId,
      });
    }

    const verified = await signInRegisteredDevice("dev_42", {
      fetchImpl: fakeFetch,
    });
    expect(verified.deviceId).toBe("dev_42");
    expect(verified.scopes).toEqual(["read"]);
    expect(mockWa.getCalls[1]).toMatchObject({
      publicKey: { userVerification: "required" },
    });
    expect(capturedVerifyBody?.assertion).toBeDefined();
  });

  it("fails closed without Ed25519 downgrade when WebAuthn or secure context is unsupported, and formats BE/BS/UV errors clearly", async () => {
    Object.defineProperty(window, "isSecureContext", {
      configurable: true,
      value: false,
    });
    expect(isBrowserWebAuthnSupported()).toBe(false);
    await expect(
      claimDeviceEnrollment({
        pairingInput: "nx_pair_no_https",
        label: "Insecure Tab",
      }),
    ).rejects.toThrow(/WebAuthn passkeys are required/i);

    saveOwnerDevice({
      deviceId: "dev_legacy_ed",
      label: "Legacy Ed",
      deviceKind: "browser",
      authKind: "ed25519",
      nodeId: "node-1",
      keyEpoch: 1,
      publicKeyFingerprint: "aa".repeat(32),
    });
    installMockWebAuthn();
    await expect(signInRegisteredDevice("dev_legacy_ed")).rejects.toThrow(/Ed25519 keys are no longer supported/i);

    expect(formatDeviceAuthErrorMessage("backup_eligible_credential_rejected", "fallback")).toMatch(/backup-eligible/i);
    expect(formatDeviceAuthErrorMessage("backed_up_credential_rejected", "fallback")).toMatch(/backed up/i);
    expect(formatDeviceAuthErrorMessage("invalid_backup_state_flags", "fallback")).toMatch(/invalid backup flags/i);
    expect(formatDeviceAuthErrorMessage("user_verification_required", "fallback")).toMatch(/User verification/i);
    expect(formatDeviceAuthErrorMessage("pairing_code_expired", "fallback")).toMatch(/pairing code has expired/i);
    expect(formatDeviceAuthErrorMessage("invalid_pairing_code", "fallback")).toMatch(/Invalid pairing code/i);
    expect(formatDeviceAuthErrorMessage("remote_access_disabled", "fallback")).toMatch(/Remote access is disabled/i);
    expect(formatDeviceAuthErrorMessage("device_not_active", "fallback")).toMatch(/revoked or is no longer active/i);
    expect(formatDeviceAuthErrorMessage("challenge_expired", "fallback")).toMatch(/challenge expired/i);
  });

  it("T-1164: claims and signs in with synced passkeys (BE=1, BS=1, signCount=0) and surfaces readable WebAuthn, non-JSON relay, and network errors", async () => {
    installMockWebAuthn("https://node.example.com", 0x05 | 0x08 | 0x10, 0);
    let capturedClaimAssertion: unknown;
    const fakeFetch = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (url === "/api/v1/device-auth/info") {
        return Response.json({ nodeId: "node-sync", keyEpoch: 1, remoteAccessEnabled: true });
      }
      if (url === "/api/v1/device-auth/enroll/claim") {
        capturedClaimAssertion = (JSON.parse(String(init?.body)) as { proofAssertion: unknown }).proofAssertion;
        return Response.json(
          {
            status: "pending_approval",
            enrollmentId: "denr_sync",
            confirmationCode: "555-123",
            expiresAt: 1_800_000_000_000,
          },
          { status: 202 },
        );
      }
      throw new Error(`Unexpected URL: ${url}`);
    }) as unknown as typeof fetch;

    const claimed = await claimDeviceEnrollment({
      pairingInput: "nx_pair_synced",
      label: "iPhone Safari",
      fetchImpl: fakeFetch,
    });
    expect(claimed.confirmationCode).toBe("555-123");
    const spkiB64 = String(
      (
        JSON.parse(
          String(
            (fakeFetch as unknown as ReturnType<typeof vi.fn>).mock.calls.find(
              (c) => String(c[0]) === "/api/v1/device-auth/enroll/claim",
            )?.[1]?.body,
          ),
        ) as { publicKeySpkiB64: string }
      ).publicKeySpkiB64,
    );
    const syncedCheck = verifyWebAuthnAssertion({
      publicKeySpkiB64: spkiB64,
      expectedChallengeB64: sha256Base64Url(
        canonicalEnrollmentProofPayload({
          nodeId: "node-sync",
          enrollmentCode: "nx_pair_synced",
          publicKeyFingerprint: claimed.publicKeyFingerprint,
        }),
      ),
      allowedOrigins: [window.location.origin],
      assertion: capturedClaimAssertion as never,
    });
    expect(syncedCheck).toMatchObject({ ok: true, signCount: 0, backupEligible: true, backupState: true });

    // Non-JSON 502/503 proxy/relay error body -> clear gateway/relay unreachable error.
    const relayDownFetch = vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url === "/api/v1/device-auth/info") {
        return new Response("<html><body>502 Bad Gateway</body></html>", {
          status: 502,
          headers: { "content-type": "text/html" },
        });
      }
      throw new Error(`Unexpected URL: ${url}`);
    }) as unknown as typeof fetch;
    await expect(
      claimDeviceEnrollment({
        pairingInput: "nx_pair_relay_502",
        label: "iPhone Safari",
        fetchImpl: relayDownFetch,
      }),
    ).rejects.toThrow(/Gateway or relay tunnel is unreachable \(HTTP 502\)/i);

    // WebAuthn NotAllowedError, SecurityError, InvalidStateError -> clear human-readable errors.
    for (const [errName, pattern] of [
      ["NotAllowedError", /Passkey prompt was cancelled or timed out/i],
      ["SecurityError", /HTTPS/i],
      ["InvalidStateError", /already registered/i],
    ] as const) {
      Object.defineProperty(navigator, "credentials", {
        configurable: true,
        value: {
          create: vi.fn(async () => {
            const err = new Error("raw dom exception");
            err.name = errName;
            throw err;
          }),
          get: vi.fn(),
        },
      });
      await expect(
        claimDeviceEnrollment({
          pairingInput: `nx_pair_${errName}`,
          label: "iPhone Safari",
          fetchImpl: fakeFetch,
        }),
      ).rejects.toThrow(pattern);
    }

    // Network failure -> clear network error message.
    const networkFailFetch = vi.fn(async () => {
      throw new TypeError("Failed to fetch");
    }) as unknown as typeof fetch;
    await expect(
      claimDeviceEnrollment({
        pairingInput: "nx_pair_net_fail",
        label: "iPhone Safari",
        fetchImpl: networkFailFetch,
      }),
    ).rejects.toThrow(/Network error reaching the host/i);

    // Missing PublicKeyCredential even on secure context -> clear message before attempting WebAuthn.
    vi.stubGlobal("PublicKeyCredential", undefined);
    expect(isBrowserWebAuthnSupported()).toBe(false);
    await expect(
      claimDeviceEnrollment({
        pairingInput: "nx_pair_no_pkc",
        label: "Old Browser",
        fetchImpl: fakeFetch,
      }),
    ).rejects.toThrow(/PublicKeyCredential|WebAuthn passkeys are required/i);

    // Sign-in failures: 403 device_not_active, 503 non-JSON relay error, WebAuthn NotAllowedError.
    installMockWebAuthn("https://node.example.com", 0x05 | 0x08 | 0x10, 0);
    const savedDevice = {
      deviceId: "dev_sync_1",
      label: "iPhone Safari",
      deviceKind: "phone" as const,
      authKind: "webauthn_es256" as const,
      nodeId: "node-sync",
      keyEpoch: 1,
      publicKeyFingerprint: "cc".repeat(32),
      credentialId: Buffer.from("cred_raw_id_1234", "utf8").toString("base64url"),
    };
    saveOwnerDevice(savedDevice);

    const revokedFetch = vi.fn(async () =>
      Response.json({ error: { code: "device_not_active", message: "device is not active" } }, { status: 403 }),
    ) as unknown as typeof fetch;
    await expect(
      signInRegisteredDevice("dev_sync_1", { device: savedDevice, fetchImpl: revokedFetch }),
    ).rejects.toThrow(/revoked or is no longer active/i);

    const verify503Fetch = vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url === "/api/v1/device-auth/challenge") {
        return Response.json({
          challengeId: "dchg_1",
          challengeB64: Buffer.from("chg").toString("base64url"),
          deviceId: "dev_sync_1",
          nodeId: "node-sync",
          keyEpoch: 1,
          expiresAt: Date.now() + 60_000,
        });
      }
      return new Response("tunnel offline", { status: 503 });
    }) as unknown as typeof fetch;
    await expect(
      signInRegisteredDevice("dev_sync_1", { device: savedDevice, fetchImpl: verify503Fetch }),
    ).rejects.toThrow(/Gateway or relay tunnel is unreachable \(HTTP 503\): tunnel offline/i);

    Object.defineProperty(navigator, "credentials", {
      configurable: true,
      value: {
        create: vi.fn(),
        get: vi.fn(async () => {
          const err = new Error("raw cancel");
          err.name = "NotAllowedError";
          throw err;
        }),
      },
    });
    await expect(
      signInRegisteredDevice("dev_sync_1", { device: savedDevice, fetchImpl: verify503Fetch }),
    ).rejects.toThrow(/Passkey prompt was cancelled or timed out/i);
  });

  it("refuses enrollment claim when /device-auth/info reports remoteAccessEnabled=false", async () => {
    installMockWebAuthn();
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

  it("Batch6 0a: passes Gateway-supplied webAuthnRpId to navigator.credentials.create (rp.id) and navigator.credentials.get (rpId)", async () => {
    const mockWa = installMockWebAuthn("https://node-abc.node.egregorelabs.io");
    const sharedRpId = "node.egregorelabs.io";

    const fakeFetch = vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url === "/api/v1/device-auth/info") {
        return Response.json({
          nodeId: "node-abc",
          keyEpoch: 2,
          remoteAccessEnabled: true,
          webAuthnRpId: sharedRpId,
        });
      }
      if (url === "/api/v1/device-auth/enroll/claim") {
        return Response.json(
          {
            status: "pending_approval",
            enrollmentId: "denr_shared_1",
            confirmationCode: "111-222",
            expiresAt: 1_800_000_000_000,
          },
          { status: 202 },
        );
      }
      if (url === "/api/v1/device-auth/challenge") {
        return Response.json({
          challengeId: "dchg_shared_1",
          challengeB64: Buffer.from("shared-rpid-challenge-32bytes!!!").toString("base64url"),
          deviceId: "dev_shared_1",
          nodeId: "node-abc",
          keyEpoch: 2,
          expiresAt: 1_800_000_120_000,
          webAuthnRpId: sharedRpId,
        });
      }
      if (url === "/api/v1/device-auth/verify") {
        return Response.json({
          sessionId: "dvs_shared_1",
          deviceId: "dev_shared_1",
          keyEpoch: 2,
          policyRevision: 1,
          expiresAt: 1_800_010_000_000,
          scopes: ["read"],
        });
      }
      throw new Error(`Unexpected URL: ${url}`);
    }) as unknown as typeof fetch;

    const claimed = await claimDeviceEnrollment({
      pairingInput: "nx_pair_shared_rpid",
      label: "Shared Relay Browser",
      fetchImpl: fakeFetch,
    });

    expect(mockWa.createCalls[0]).toMatchObject({
      publicKey: {
        rp: { id: sharedRpId },
      },
    });
    expect(mockWa.getCalls[0]).toMatchObject({
      publicKey: {
        rpId: sharedRpId,
      },
    });

    const saved = {
      deviceId: "dev_shared_1",
      label: claimed.label,
      deviceKind: claimed.deviceKind,
      authKind: claimed.authKind,
      nodeId: "node-abc",
      keyEpoch: 2,
      publicKeyFingerprint: claimed.publicKeyFingerprint,
      credentialId: claimed.credentialId,
    };
    saveOwnerDevice(saved);

    await signInRegisteredDevice("dev_shared_1", { device: saved, fetchImpl: fakeFetch });
    expect(mockWa.getCalls[1]).toMatchObject({
      publicKey: {
        rpId: sharedRpId,
      },
    });
  });
});

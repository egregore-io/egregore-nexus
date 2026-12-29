import { createHash, generateKeyPairSync, sign } from "node:crypto";
import { chmodSync, mkdirSync, mkdtempSync, rmSync, symlinkSync, unlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { handleHeadlessGatewayRequest } from "../gateway/headless";
import { serveWebconsoleStatic } from "../gateway/webconsoleStatic";
import { classifyTunnelHttpRoute } from "../remote/tunnelProtocol";
import {
  ANDROID_APP_LINKS_ENV,
  ANDROID_APP_LINKS_SUBDIR,
  resolveAllowedAndroidWebAuthnOrigins,
  resolveConfiguredAndroidAppLinks,
  sha256CertFingerprintToAndroidOrigin,
} from "./androidAssetLinks";
import { verifyWebAuthnAssertion } from "./crypto";
import { resolveAllowedWebAuthnOrigins, resolveAllowedWebAuthnRpIds } from "./routes";
import type { RemoteAccessPolicyState } from "./store";

const SAMPLE_PACKAGE = "com.example.mobile.app";
const SAMPLE_FINGERPRINT =
  "90:EF:57:C9:A5:F0:A6:E3:50:9A:82:87:C8:84:4A:71:07:A4:FF:AA:C1:0D:AC:6C:9E:5A:BC:2E:CE:24:41:0D";
const SAMPLE_ANDROID_ORIGIN = "android:apk-key-hash:kO9XyaXwpuNQmoKHyIRKcQek_6rBDaxsnlq8Ls4kQQ0";
const OTHER_FINGERPRINT =
  "11:22:33:44:55:66:77:88:99:AA:BB:CC:DD:EE:FF:00:11:22:33:44:55:66:77:88:99:AA:BB:CC:DD:EE:FF:00";

function makeSignedAssertion(params: {
  origin: string;
  rpId: string;
  challengeB64: string;
  type?: "webauthn.get" | "webauthn.create";
}) {
  const { publicKey, privateKey } = generateKeyPairSync("ec", { namedCurve: "P-256" });
  const publicKeySpkiB64 = (
    publicKey.export({ format: "der", type: "spki" }) as Buffer
  ).toString("base64");
  const clientDataJSON = Buffer.from(
    JSON.stringify({
      type: params.type ?? "webauthn.get",
      challenge: params.challengeB64,
      origin: params.origin,
      crossOrigin: false,
    }),
    "utf8",
  );
  const rpIdHash = createHash("sha256").update(params.rpId).digest();
  // UP (0x01) | UV (0x04) = 0x05; signCount = 1
  const flagsAndCounter = Buffer.from([0x05, 0x00, 0x00, 0x00, 0x01]);
  const authenticatorData = Buffer.concat([rpIdHash, flagsAndCounter]);
  const clientDataHash = createHash("sha256").update(clientDataJSON).digest();
  const signature = sign("sha256", Buffer.concat([authenticatorData, clientDataHash]), privateKey);
  return {
    publicKeySpkiB64,
    assertion: {
      clientDataJSONB64: clientDataJSON.toString("base64"),
      authenticatorDataB64: authenticatorData.toString("base64"),
      signatureB64: signature.toString("base64"),
    },
  };
}

function makePolicy(enabled: boolean): RemoteAccessPolicyState {
  return {
    enabled,
    carrierMode: "relay",
    publicUrl: null,
    relayUrl: "https://relay.example.test",
    relayConsentAt: enabled ? 1_700_000_000_000 : null,
    relayConsentHost: enabled ? "relay.example.test" : null,
    chosenAt: enabled ? 1_700_000_000_000 : null,
    policyRevision: 1,
    updatedAt: 1_700_000_000_000,
  };
}

describe("data-driven Gateway/Relay DAL and Android WebAuthn origin", () => {
  const tempDirs: string[] = [];

  function makeTempDir(prefix: string): string {
    const dir = mkdtempSync(join(tmpdir(), prefix));
    tempDirs.push(dir);
    return dir;
  }

  afterEach(() => {
    while (tempDirs.length > 0) {
      const dir = tempDirs.pop();
      if (dir) rmSync(dir, { recursive: true, force: true });
    }
  });

  it("is empty by default and falls through unchanged on Gateway and Relay", async () => {
    const distDir = makeTempDir("nexus-dal-default-dist-");
    const nexusHome = makeTempDir("nexus-dal-default-home-");
    writeFileSync(join(distDir, "index.html"), "<!doctype html><html><body>SPA</body></html>");

    expect(resolveConfiguredAndroidAppLinks({ env: {}, nexusHome })).toEqual([]);
    expect(resolveAllowedAndroidWebAuthnOrigins({ env: {}, nexusHome })).toEqual([]);

    // Gateway static handler falls through to SPA index.html when empty.
    const staticRes = await serveWebconsoleStatic(
      new Request("https://node-1.relay.example.test/.well-known/assetlinks.json"),
      { distDir, env: {}, nexusHome },
    );
    expect(staticRes.status).toBe(200);
    expect(staticRes.headers.get("content-type")).toBe("text/html; charset=utf-8");

    // Relay/headless handler falls through to 404 when empty.
    const relayRes = await handleHeadlessGatewayRequest(
      new Request("https://relay.example.test/.well-known/assetlinks.json"),
      undefined,
      { NEXUS_HOME: nexusHome },
    );
    expect(relayRes.status).toBe(404);
  });

  it("serves /.well-known/assetlinks.json on Gateway and Relay when configured via env", async () => {
    const distDir = makeTempDir("nexus-dal-env-dist-");
    const nexusHome = makeTempDir("nexus-dal-env-home-");
    writeFileSync(join(distDir, "index.html"), "<!doctype html><html><body>SPA</body></html>");

    expect(classifyTunnelHttpRoute("GET", "/.well-known/assetlinks.json")).toBe("static");

    const env: NodeJS.ProcessEnv = {
      NEXUS_HOME: nexusHome,
      [ANDROID_APP_LINKS_ENV]: JSON.stringify([
        { packageName: SAMPLE_PACKAGE, sha256CertFingerprint: SAMPLE_FINGERPRINT },
      ]),
    };

    // Gateway tunneled static route serves 200 application/json ahead of SPA fallback.
    const gwRes = await serveWebconsoleStatic(
      new Request("https://node-1.relay.example.test/.well-known/assetlinks.json"),
      { distDir, env, nexusHome },
    );
    expect(gwRes.status).toBe(200);
    expect(gwRes.headers.get("location")).toBeNull();
    expect(gwRes.headers.get("content-type")).toBe("application/json");
    const gwBody = (await gwRes.json()) as Array<{
      relation: string[];
      target: {
        namespace: string;
        package_name: string;
        sha256_cert_fingerprints: string[];
      };
    }>;
    expect(gwBody).toEqual([
      {
        relation: ["delegate_permission/common.get_login_creds"],
        target: {
          namespace: "android_app",
          package_name: SAMPLE_PACKAGE,
          sha256_cert_fingerprints: [SAMPLE_FINGERPRINT],
        },
      },
    ]);

    // Relay apex handler serves the exact same 200 application/json (GET and HEAD).
    const relayRes = await handleHeadlessGatewayRequest(
      new Request("https://relay.example.test/.well-known/assetlinks.json"),
      undefined,
      env,
    );
    expect(relayRes.status).toBe(200);
    expect(relayRes.headers.get("location")).toBeNull();
    expect(relayRes.headers.get("content-type")).toBe("application/json");
    expect(await relayRes.json()).toEqual(gwBody);

    const relayHeadRes = await handleHeadlessGatewayRequest(
      new Request("https://relay.example.test/.well-known/assetlinks.json", { method: "HEAD" }),
      undefined,
      env,
    );
    expect(relayHeadRes.status).toBe(200);
    expect(relayHeadRes.headers.get("content-type")).toBe("application/json");
    expect(await relayHeadRes.text()).toBe("");
  });

  it("loads owner-only (0700/0600) runtime registration files and fails closed on loose perms or symlinks", async () => {
    const distDir = makeTempDir("nexus-dal-reg-dist-");
    const nexusHome = makeTempDir("nexus-dal-reg-home-");
    writeFileSync(join(distDir, "index.html"), "<!doctype html><html><body>SPA</body></html>");

    const regDir = join(nexusHome, ANDROID_APP_LINKS_SUBDIR);
    mkdirSync(regDir, { mode: 0o700 });
    chmodSync(regDir, 0o700);

    const regFile = join(regDir, "client-app.json");
    writeFileSync(
      regFile,
      JSON.stringify({
        packageName: SAMPLE_PACKAGE,
        sha256CertFingerprint: SAMPLE_FINGERPRINT,
      }),
      { mode: 0o600 },
    );
    chmodSync(regFile, 0o600);

    // Loose file permissions (0644) are ignored.
    const looseFile = join(regDir, "loose.json");
    writeFileSync(
      looseFile,
      JSON.stringify({
        packageName: "com.example.loose.app",
        sha256CertFingerprint: OTHER_FINGERPRINT,
      }),
      { mode: 0o644 },
    );
    chmodSync(looseFile, 0o644);

    // Symlinks are ignored.
    const outsideFile = join(nexusHome, "outside.json");
    writeFileSync(
      outsideFile,
      JSON.stringify({
        packageName: "com.example.symlink.app",
        sha256CertFingerprint: OTHER_FINGERPRINT,
      }),
      { mode: 0o600 },
    );
    symlinkSync(outsideFile, join(regDir, "link.json"));

    const entries = resolveConfiguredAndroidAppLinks({ env: {}, nexusHome });
    expect(entries).toEqual([
      {
        packageName: SAMPLE_PACKAGE,
        sha256CertFingerprint: SAMPLE_FINGERPRINT,
        relations: ["delegate_permission/common.get_login_creds"],
      },
    ]);

    const res = await serveWebconsoleStatic(
      new Request("https://node-1.relay.example.test/.well-known/assetlinks.json"),
      { distDir, env: {}, nexusHome },
    );
    expect(res.status).toBe(200);
    expect(res.headers.get("content-type")).toBe("application/json");

    // Removing the registration file immediately disables DAL (falls through to SPA).
    unlinkSync(regFile);
    const afterRemove = await serveWebconsoleStatic(
      new Request("https://node-1.relay.example.test/.well-known/assetlinks.json"),
      { distDir, env: {}, nexusHome },
    );
    expect(afterRemove.status).toBe(200);
    expect(afterRemove.headers.get("content-type")).toBe("text/html; charset=utf-8");
  });

  it("rejects wildcards and malformed package/fingerprint entries", () => {
    const nexusHome = makeTempDir("nexus-dal-invalid-home-");
    expect(sha256CertFingerprintToAndroidOrigin(SAMPLE_FINGERPRINT)).toBe(SAMPLE_ANDROID_ORIGIN);
    expect(sha256CertFingerprintToAndroidOrigin("*")).toBeNull();
    expect(sha256CertFingerprintToAndroidOrigin("90:EF:57")).toBeNull();

    const parsed = resolveConfiguredAndroidAppLinks({
      env: {
        [ANDROID_APP_LINKS_ENV]: JSON.stringify([
          { packageName: "com.example.*", sha256CertFingerprint: SAMPLE_FINGERPRINT },
          { packageName: SAMPLE_PACKAGE, sha256CertFingerprint: "*" },
          { packageName: "bad pkg", sha256CertFingerprint: SAMPLE_FINGERPRINT },
          { packageName: SAMPLE_PACKAGE, sha256CertFingerprint: SAMPLE_FINGERPRINT, relations: [] },
          { packageName: SAMPLE_PACKAGE, sha256CertFingerprint: SAMPLE_FINGERPRINT, relations: ["*"] },
          {
            packageName: SAMPLE_PACKAGE,
            sha256CertFingerprint: SAMPLE_FINGERPRINT,
            relations: ["delegate_permission/common.arbitrary"],
          },
          {
            packageName: SAMPLE_PACKAGE,
            sha256CertFingerprint: OTHER_FINGERPRINT,
            relations: [
              "delegate_permission/common.get_login_creds",
              "delegate_permission/common.handle_all_urls",
            ],
          },
        ]),
      },
      nexusHome,
    });
    expect(parsed).toEqual([
      {
        packageName: SAMPLE_PACKAGE,
        sha256CertFingerprint: OTHER_FINGERPRINT,
        relations: [
          "delegate_permission/common.get_login_creds",
          "delegate_permission/common.handle_all_urls",
        ],
      },
    ]);
  });

  it("accepts only the exact configured android:apk-key-hash origin in WebAuthn verification", () => {
    const challengeB64 = Buffer.from("t1302-android-challenge-bytes").toString("base64url");
    const valid = makeSignedAssertion({
      origin: SAMPLE_ANDROID_ORIGIN,
      rpId: "relay.example.test",
      challengeB64,
    });

    const okResult = verifyWebAuthnAssertion({
      publicKeySpkiB64: valid.publicKeySpkiB64,
      expectedChallengeB64: challengeB64,
      allowedOrigins: ["https://node-1.relay.example.test", SAMPLE_ANDROID_ORIGIN],
      allowedRpIds: ["relay.example.test"],
      assertion: valid.assertion,
    });
    expect(okResult.ok).toBe(true);
    if (okResult.ok) {
      expect(okResult.rpId).toBe("relay.example.test");
    }

    const otherOrigin = sha256CertFingerprintToAndroidOrigin(OTHER_FINGERPRINT)!;
    const other = makeSignedAssertion({
      origin: otherOrigin,
      rpId: "relay.example.test",
      challengeB64,
    });
    expect(
      verifyWebAuthnAssertion({
        publicKeySpkiB64: other.publicKeySpkiB64,
        expectedChallengeB64: challengeB64,
        allowedOrigins: [SAMPLE_ANDROID_ORIGIN],
        allowedRpIds: ["relay.example.test"],
        assertion: other.assertion,
      }),
    ).toEqual({ ok: false, reason: "origin_not_allowed" });

    expect(
      verifyWebAuthnAssertion({
        publicKeySpkiB64: valid.publicKeySpkiB64,
        expectedChallengeB64: challengeB64,
        allowedOrigins: ["android:apk-key-hash:*"],
        allowedRpIds: ["relay.example.test"],
        assertion: valid.assertion,
      }),
    ).toEqual({ ok: false, reason: "origin_not_allowed" });

    const malformed = makeSignedAssertion({
      origin: "android:apk-key-hash:too-short",
      rpId: "relay.example.test",
      challengeB64,
    });
    expect(
      verifyWebAuthnAssertion({
        publicKeySpkiB64: malformed.publicKeySpkiB64,
        expectedChallengeB64: challengeB64,
        allowedOrigins: ["android:apk-key-hash:too-short"],
        allowedRpIds: ["relay.example.test"],
        assertion: malformed.assertion,
      }),
    ).toEqual({ ok: false, reason: "invalid_origin" });

    expect(
      verifyWebAuthnAssertion({
        publicKeySpkiB64: valid.publicKeySpkiB64,
        expectedChallengeB64: challengeB64,
        allowedOrigins: [SAMPLE_ANDROID_ORIGIN],
        assertion: valid.assertion,
      }),
    ).toEqual({ ok: false, reason: "rpid_hash_mismatch" });

    const wrongRp = makeSignedAssertion({
      origin: SAMPLE_ANDROID_ORIGIN,
      rpId: "evil.example.com",
      challengeB64,
    });
    expect(
      verifyWebAuthnAssertion({
        publicKeySpkiB64: wrongRp.publicKeySpkiB64,
        expectedChallengeB64: challengeB64,
        allowedOrigins: [SAMPLE_ANDROID_ORIGIN],
        allowedRpIds: ["relay.example.test"],
        assertion: wrongRp.assertion,
      }),
    ).toEqual({ ok: false, reason: "rpid_hash_mismatch" });
  });

  it("derives WebAuthn Android origins from the configured list only when remote access is enabled", () => {
    const nexusHome = makeTempDir("nexus-dal-origins-home-");
    const req = new Request(
      "https://7c45f2b5-aafc-52cd-a731-83d661ea3806.relay.example.test/api/v1/device-auth/verify",
      { method: "POST" },
    );
    const enabledPolicy = makePolicy(true);

    // Empty config -> no Android origins.
    const emptyOrigins = resolveAllowedWebAuthnOrigins(
      req,
      enabledPolicy,
      { nexusHome },
      "https://7c45f2b5-aafc-52cd-a731-83d661ea3806.relay.example.test",
      "7c45f2b5-aafc-52cd-a731-83d661ea3806",
    );
    expect(emptyOrigins.some((o) => o.startsWith("android:"))).toBe(false);

    // Configured entry -> exact Android origin included when enabled, excluded when disabled.
    const configuredOrigins = resolveAllowedWebAuthnOrigins(
      req,
      enabledPolicy,
      {
        nexusHome,
        androidAppLinks: [
          { packageName: SAMPLE_PACKAGE, sha256CertFingerprint: SAMPLE_FINGERPRINT },
        ],
      },
      "https://7c45f2b5-aafc-52cd-a731-83d661ea3806.relay.example.test",
      "7c45f2b5-aafc-52cd-a731-83d661ea3806",
    );
    expect(configuredOrigins).toContain(SAMPLE_ANDROID_ORIGIN);
    expect(resolveAllowedWebAuthnRpIds(configuredOrigins, enabledPolicy)).toEqual([
      "relay.example.test",
    ]);

    const disabledOrigins = resolveAllowedWebAuthnOrigins(
      req,
      makePolicy(false),
      {
        nexusHome,
        androidAppLinks: [
          { packageName: SAMPLE_PACKAGE, sha256CertFingerprint: SAMPLE_FINGERPRINT },
        ],
      },
      null,
      "7c45f2b5-aafc-52cd-a731-83d661ea3806",
    );
    expect(disabledOrigins).not.toContain(SAMPLE_ANDROID_ORIGIN);
  });
});

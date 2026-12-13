import {
  createHash,
  createPublicKey,
  timingSafeEqual,
  verify as cryptoVerify,
  type KeyObject,
} from "node:crypto";
import { isIP } from "node:net";
import { isValidAndroidApkKeyHashOrigin } from "./androidAssetLinks";

export const DEVICE_KINDS = ["phone", "browser", "desktop"] as const;
export type DeviceKind = (typeof DEVICE_KINDS)[number];

export const DEVICE_AUTH_KINDS = ["ed25519", "webauthn_es256"] as const;
export type DeviceAuthKind = (typeof DEVICE_AUTH_KINDS)[number];

export const ALLOWED_DEVICE_SCOPES = ["read", "message", "operate"] as const;
export type DeviceScope = (typeof ALLOWED_DEVICE_SCOPES)[number];

export const ALLOWED_DEVICE_OPERATE_ACTIONS = ["stop", "resume", "launch"] as const;
export type DeviceOperateAction = (typeof ALLOWED_DEVICE_OPERATE_ACTIONS)[number];

/**
 * Typed resource & action grants matching Core `RemoteDeviceResources`.
 * Empty `agentIds` / `threadIds` NEVER mean "all"; denies ALWAYS win over allows.
 */
export interface DeviceResourceSelection {
  agentIds: string[];
  threadIds: string[];
  projectIds: string[];
  operateActions: DeviceOperateAction[];
  denyAgentIds: string[];
  denyThreadIds: string[];
}

export function emptyDeviceResources(): DeviceResourceSelection {
  return {
    agentIds: [],
    threadIds: [],
    projectIds: [],
    operateActions: [],
    denyAgentIds: [],
    denyThreadIds: [],
  };
}

function uniqueStringList(raw: unknown, field: string): string[] {
  if (raw === undefined || raw === null) return [];
  if (!Array.isArray(raw)) {
    throw new DeviceCryptoError(`${field} must be an array of strings`, "invalid_device_resources");
  }
  const seen = new Set<string>();
  for (const entry of raw) {
    if (typeof entry !== "string") {
      throw new DeviceCryptoError(`${field} entries must be strings`, "invalid_device_resources");
    }
    const clean = entry.trim();
    if (!clean) continue;
    seen.add(clean);
  }
  return [...seen];
}

export function normalizeDeviceResources(raw: unknown): DeviceResourceSelection {
  if (raw === undefined || raw === null) return emptyDeviceResources();
  if (typeof raw !== "object" || Array.isArray(raw)) {
    throw new DeviceCryptoError("resources must be an object", "invalid_device_resources");
  }
  const rec = raw as Record<string, unknown>;
  const rawActions = uniqueStringList(rec.operateActions, "resources.operateActions");
  const operateActions: DeviceOperateAction[] = [];
  for (const action of rawActions) {
    if (!ALLOWED_DEVICE_OPERATE_ACTIONS.includes(action as DeviceOperateAction)) {
      throw new DeviceCryptoError(
        `unsupported operate action: ${action} (allowed: ${ALLOWED_DEVICE_OPERATE_ACTIONS.join(", ")})`,
        "invalid_operate_action",
      );
    }
    operateActions.push(action as DeviceOperateAction);
  }
  return {
    agentIds: uniqueStringList(rec.agentIds, "resources.agentIds"),
    threadIds: uniqueStringList(rec.threadIds, "resources.threadIds"),
    projectIds: uniqueStringList(rec.projectIds, "resources.projectIds"),
    operateActions,
    denyAgentIds: uniqueStringList(rec.denyAgentIds, "resources.denyAgentIds"),
    denyThreadIds: uniqueStringList(rec.denyThreadIds, "resources.denyThreadIds"),
  };
}

export interface WebAuthnAssertionInput {
  authenticatorDataB64: string;
  clientDataJSONB64: string;
  signatureB64: string;
  type?: "webauthn.get" | "webauthn.create";
}

export interface WebAuthnVerificationResult {
  ok: true;
  origin: string;
  rpId: string;
  signCount: number;
  backupEligible: boolean;
  backupState: boolean;
}

export interface WebAuthnVerificationFailure {
  ok: false;
  reason: string;
}

export class DeviceCryptoError extends Error {
  readonly code: string;

  constructor(message: string, code = "invalid_device_key") {
    super(message);
    this.name = "DeviceCryptoError";
    this.code = code;
  }
}

export function sha256Buffer(input: string | Uint8Array): Buffer {
  return createHash("sha256").update(input).digest();
}

export function sha256Hex(input: string | Uint8Array): string {
  return createHash("sha256").update(input).digest("hex");
}

export function sha256Base64Url(input: string | Uint8Array): string {
  return createHash("sha256").update(input).digest("base64url");
}

/** Strictly decode base64 or base64url bytes, returning null on invalid input. */
export function decodeBase64Strict(value: string): Buffer | null {
  if (typeof value !== "string") return null;
  const trimmed = value.trim();
  if (!trimmed || !/^[A-Za-z0-9+/_-]+={0,2}$/.test(trimmed)) return null;
  const normalized = trimmed.replace(/-/g, "+").replace(/_/g, "/");
  const mod = normalized.length % 4;
  if (mod === 1) return null;
  const padded = mod === 0 ? normalized : normalized + "=".repeat(4 - mod);
  const decoded = Buffer.from(padded, "base64");
  return decoded.length > 0 ? decoded : null;
}

/** Constant-time string comparison over UTF-8 bytes. */
export function timingSafeEqualString(a: string, b: string): boolean {
  const bufA = Buffer.from(a, "utf8");
  const bufB = Buffer.from(b, "utf8");
  if (bufA.length !== bufB.length) return false;
  return timingSafeEqual(bufA, bufB);
}

/**
 * Parse and validate a device SPKI public key against its declared `authKind`.
 * Returns canonical base64 SPKI DER and SHA-256 hex fingerprint.
 */
export function normalizeAndValidateDevicePublicKey(
  authKind: DeviceAuthKind,
  publicKeySpkiB64: string,
): { spkiB64: string; fingerprint: string; keyObject: KeyObject } {
  const der = decodeBase64Strict(publicKeySpkiB64);
  if (!der) {
    throw new DeviceCryptoError("invalid base64 SPKI public key", "invalid_public_key");
  }
  let keyObject: KeyObject;
  try {
    keyObject = createPublicKey({ key: der, format: "der", type: "spki" });
  } catch {
    throw new DeviceCryptoError("malformed SPKI DER public key", "invalid_public_key");
  }

  if (authKind === "ed25519") {
    if (keyObject.asymmetricKeyType !== "ed25519") {
      throw new DeviceCryptoError(
        `expected ed25519 public key, got ${String(keyObject.asymmetricKeyType)}`,
        "invalid_public_key",
      );
    }
  } else if (authKind === "webauthn_es256") {
    if (
      keyObject.asymmetricKeyType !== "ec" ||
      keyObject.asymmetricKeyDetails?.namedCurve !== "prime256v1"
    ) {
      throw new DeviceCryptoError(
        "expected P-256 (prime256v1) EC public key for webauthn_es256",
        "invalid_public_key",
      );
    }
  } else {
    throw new DeviceCryptoError(`unsupported authKind: ${String(authKind)}`, "invalid_auth_kind");
  }

  const canonicalDer = keyObject.export({ format: "der", type: "spki" }) as Buffer;
  return {
    spkiB64: canonicalDer.toString("base64"),
    fingerprint: sha256Hex(canonicalDer),
    keyObject,
  };
}

/** Canonical proof-of-possession payload signed during pairing enrollment claim. */
export function canonicalEnrollmentProofPayload(params: {
  nodeId: string;
  enrollmentCode: string;
  publicKeyFingerprint: string;
}): Buffer {
  return Buffer.from(
    `nexus-device-enroll-v1|${params.nodeId}|${params.enrollmentCode}|${params.publicKeyFingerprint}`,
    "utf8",
  );
}

/** Canonical authentication challenge payload signed during Ed25519 verify. */
export function canonicalDeviceAuthPayload(params: {
  nodeId: string;
  deviceId: string;
  keyEpoch: number;
  challengeB64: string;
}): Buffer {
  return Buffer.from(
    `nexus-device-auth-v1|${params.nodeId}|${params.deviceId}|${params.keyEpoch}|${params.challengeB64}`,
    "utf8",
  );
}

export function verifyEd25519Signature(
  publicKeySpkiB64: string,
  payload: Uint8Array,
  signatureB64: string,
): boolean {
  try {
    const { keyObject } = normalizeAndValidateDevicePublicKey("ed25519", publicKeySpkiB64);
    const sig = decodeBase64Strict(signatureB64);
    if (!sig) return false;
    return cryptoVerify(null, payload, keyObject, sig);
  } catch {
    return false;
  }
}

export function verifyEs256Signature(
  publicKeySpkiB64: string,
  payload: Uint8Array,
  signatureB64: string,
): boolean {
  try {
    const { keyObject } = normalizeAndValidateDevicePublicKey("webauthn_es256", publicKeySpkiB64);
    const sig = decodeBase64Strict(signatureB64);
    if (!sig) return false;
    return cryptoVerify("sha256", payload, keyObject, sig);
  } catch {
    return false;
  }
}

function isIpLiteralHost(host: string): boolean {
  const unbracketed = host.startsWith("[") && host.endsWith("]") ? host.slice(1, -1) : host;
  return isIP(unbracketed) !== 0;
}

/**
 * Check whether `rpId` is valid for `originHost` per W3C WebAuthn Level 3:
 * exact host match (required for IP literals) or a registrable domain suffix,
 * rejecting bare single-label TLDs such as `"io"` (except `"localhost"`).
 */
export function isValidWebAuthnRpIdForOrigin(rpId: string, originHost: string): boolean {
  const normalizedRpId = rpId.trim().replace(/\.+$/, "").toLowerCase();
  const normalizedHost = originHost.trim().replace(/\.+$/, "").toLowerCase();
  if (!normalizedRpId || !normalizedHost) return false;

  if (isIpLiteralHost(normalizedHost) || isIpLiteralHost(normalizedRpId)) {
    return normalizedRpId === normalizedHost;
  }

  if (!normalizedRpId.includes(".")) {
    if (normalizedRpId !== "localhost") return false;
    return normalizedHost === "localhost" || normalizedHost.endsWith(".localhost");
  }

  if (normalizedRpId.startsWith(".") || normalizedRpId.endsWith(".") || normalizedRpId.includes("..")) {
    return false;
  }

  return normalizedHost === normalizedRpId || normalizedHost.endsWith(`.${normalizedRpId}`);
}

/**
 * Verify a WebAuthn ES256 (ECDSA P-256 SHA-256) assertion using `node:crypto`:
 * checks `clientDataJSON.type`, exact `challenge`, strict `origin` allowlist,
 * `authenticatorData` RP ID hash, UP=1, UV=1, valid backup flags (allowing synced
 * passkeys BE=1 while rejecting W3C-invalid BE=0 && BS=1), and ECDSA signature
 * over `authenticatorData || sha256(clientDataJSON)`.
 */
export function verifyWebAuthnAssertion(params: {
  publicKeySpkiB64: string;
  expectedChallengeB64: string;
  allowedOrigins: readonly string[];
  expectedType?: "webauthn.get" | "webauthn.create";
  expectedRpId?: string;
  allowedRpIds?: readonly string[];
  assertion: WebAuthnAssertionInput;
}): WebAuthnVerificationResult | WebAuthnVerificationFailure {
  let keyObject: KeyObject;
  try {
    keyObject = normalizeAndValidateDevicePublicKey("webauthn_es256", params.publicKeySpkiB64).keyObject;
  } catch (error) {
    return { ok: false, reason: error instanceof Error ? error.message : "invalid_public_key" };
  }

  const clientDataRaw = decodeBase64Strict(params.assertion.clientDataJSONB64);
  if (!clientDataRaw) {
    return { ok: false, reason: "invalid_client_data_encoding" };
  }
  let clientData: Record<string, unknown>;
  try {
    const parsed = JSON.parse(clientDataRaw.toString("utf8"));
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
      return { ok: false, reason: "invalid_client_data_json" };
    }
    clientData = parsed as Record<string, unknown>;
  } catch {
    return { ok: false, reason: "invalid_client_data_json" };
  }

  const expectedType = params.expectedType ?? "webauthn.get";
  if (clientData.type !== expectedType) {
    return { ok: false, reason: "invalid_client_data_type" };
  }

  if (typeof clientData.challenge !== "string" || !clientData.challenge) {
    return { ok: false, reason: "missing_challenge" };
  }
  const normalizedExpectedChallenge = params.expectedChallengeB64.replace(/=+$/, "");
  const normalizedActualChallenge = clientData.challenge.replace(/=+$/, "");
  if (!timingSafeEqualString(normalizedActualChallenge, normalizedExpectedChallenge)) {
    return { ok: false, reason: "challenge_mismatch" };
  }

  if (typeof clientData.origin !== "string" || !clientData.origin) {
    return { ok: false, reason: "missing_origin" };
  }
  const isAndroidOrigin = isValidAndroidApkKeyHashOrigin(clientData.origin);
  let parsedOrigin: URL | null = null;
  if (!isAndroidOrigin) {
    try {
      parsedOrigin = new URL(clientData.origin);
    } catch {
      return { ok: false, reason: "invalid_origin" };
    }
    if (parsedOrigin.origin !== clientData.origin) {
      return { ok: false, reason: "invalid_origin" };
    }
  }
  if (!params.allowedOrigins.includes(clientData.origin)) {
    return { ok: false, reason: "origin_not_allowed" };
  }

  const authData = decodeBase64Strict(params.assertion.authenticatorDataB64);
  if (!authData || authData.length < 37) {
    return { ok: false, reason: "invalid_authenticator_data" };
  }

  const candidateRpIds =
    params.allowedRpIds !== undefined
      ? params.allowedRpIds
      : params.expectedRpId !== undefined
        ? [params.expectedRpId]
        : parsedOrigin
          ? [parsedOrigin.hostname]
          : [];
  const actualRpIdHash = authData.subarray(0, 32);
  let rpId: string | null = null;
  for (const candidate of candidateRpIds) {
    const normalized = candidate.trim().replace(/\.+$/, "").toLowerCase();
    const rpIdValid = isAndroidOrigin
      ? isValidWebAuthnRpIdForOrigin(normalized, normalized)
      : isValidWebAuthnRpIdForOrigin(normalized, parsedOrigin!.hostname);
    if (!rpIdValid) {
      continue;
    }
    if (timingSafeEqual(actualRpIdHash, sha256Buffer(normalized))) {
      rpId = normalized;
      break;
    }
  }
  if (!rpId) {
    return { ok: false, reason: "rpid_hash_mismatch" };
  }

  const flags = authData[32]!;
  // Bit 0 (0x01) = User Present (UP) MUST be set.
  if ((flags & 0x01) === 0) {
    return { ok: false, reason: "user_presence_required" };
  }
  // Bit 2 (0x04) = User Verified (UV) is UNCONDITIONALLY REQUIRED.
  if ((flags & 0x04) === 0) {
    return { ok: false, reason: "user_verification_required" };
  }
  // Bit 3 (0x08) = Backup Eligibility (BE), Bit 4 (0x10) = Backup State (BS).
  // Per W3C WebAuthn Level 3, synced passkeys (iCloud Keychain, Google Password Manager)
  // legitimately set BE=1 (with BS=0 or BS=1). Reject only the invalid spec state BE=0 && BS=1.
  const backupEligible = (flags & 0x08) !== 0;
  const backupState = (flags & 0x10) !== 0;
  if (!backupEligible && backupState) {
    return { ok: false, reason: "invalid_backup_state_flags" };
  }

  const signCount = authData.readUInt32BE(33);
  const signature = decodeBase64Strict(params.assertion.signatureB64);
  if (!signature) {
    return { ok: false, reason: "invalid_signature_encoding" };
  }

  const clientDataHash = sha256Buffer(clientDataRaw);
  const signedData = Buffer.concat([authData, clientDataHash]);
  let valid = false;
  try {
    valid = cryptoVerify("sha256", signedData, keyObject, signature);
  } catch {
    valid = false;
  }
  if (!valid) {
    return { ok: false, reason: "invalid_signature" };
  }

  return {
    ok: true,
    origin: clientData.origin,
    rpId,
    signCount,
    backupEligible,
    backupState,
  };
}

export function verifyEnrollmentProof(params: {
  authKind: DeviceAuthKind;
  publicKeySpkiB64: string;
  nodeId: string;
  enrollmentCode: string;
  proofSignatureB64?: string;
  proofAssertion?: WebAuthnAssertionInput;
  allowedOrigins: readonly string[];
  allowedRpIds?: readonly string[];
}): { ok: true } | { ok: false; reason: string } {
  let fingerprint: string;
  try {
    fingerprint = normalizeAndValidateDevicePublicKey(
      params.authKind,
      params.publicKeySpkiB64,
    ).fingerprint;
  } catch (error) {
    return { ok: false, reason: error instanceof Error ? error.message : "invalid_public_key" };
  }

  const payload = canonicalEnrollmentProofPayload({
    nodeId: params.nodeId,
    enrollmentCode: params.enrollmentCode,
    publicKeyFingerprint: fingerprint,
  });

  if (params.authKind === "ed25519") {
    if (!params.proofSignatureB64) {
      return { ok: false, reason: "missing_proof_signature" };
    }
    return verifyEd25519Signature(params.publicKeySpkiB64, payload, params.proofSignatureB64)
      ? { ok: true }
      : { ok: false, reason: "invalid_proof_signature" };
  }

  if (!params.proofAssertion) {
    return { ok: false, reason: "missing_webauthn_assertion" };
  }
  const assertionType =
    params.proofAssertion.type === "webauthn.create" ? "webauthn.create" : "webauthn.get";
  const expectedChallengeB64 = sha256Base64Url(payload);
  const verified = verifyWebAuthnAssertion({
    publicKeySpkiB64: params.publicKeySpkiB64,
    expectedChallengeB64,
    allowedOrigins: params.allowedOrigins,
    allowedRpIds: params.allowedRpIds,
    expectedType: assertionType,
    assertion: params.proofAssertion,
  });
  return verified.ok ? { ok: true } : { ok: false, reason: verified.reason };
}

export function verifyDeviceAuthProof(params: {
  authKind: DeviceAuthKind;
  publicKeySpkiB64: string;
  nodeId: string;
  deviceId: string;
  keyEpoch: number;
  challengeB64: string;
  signatureB64?: string;
  assertion?: WebAuthnAssertionInput;
  allowedOrigins: readonly string[];
  allowedRpIds?: readonly string[];
}): { ok: true } | { ok: false; reason: string } {
  if (params.authKind === "ed25519") {
    if (!params.signatureB64) {
      return { ok: false, reason: "missing_signature" };
    }
    const payload = canonicalDeviceAuthPayload({
      nodeId: params.nodeId,
      deviceId: params.deviceId,
      keyEpoch: params.keyEpoch,
      challengeB64: params.challengeB64,
    });
    return verifyEd25519Signature(params.publicKeySpkiB64, payload, params.signatureB64)
      ? { ok: true }
      : { ok: false, reason: "invalid_signature" };
  }

  if (!params.assertion) {
    return { ok: false, reason: "missing_webauthn_assertion" };
  }
  const verified = verifyWebAuthnAssertion({
    publicKeySpkiB64: params.publicKeySpkiB64,
    expectedChallengeB64: params.challengeB64,
    allowedOrigins: params.allowedOrigins,
    allowedRpIds: params.allowedRpIds,
    expectedType: "webauthn.get",
    assertion: params.assertion,
  });
  return verified.ok ? { ok: true } : { ok: false, reason: verified.reason };
}

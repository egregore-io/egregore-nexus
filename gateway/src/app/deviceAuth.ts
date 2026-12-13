import type { DeviceScope, WhoamiRow } from "@shared/readView";
import { gatewayFetch } from "./gatewayClient";

export const OWNER_DEVICE_STORAGE_KEY = "nexus.ownerDevice.v1";
const IDB_NAME = "nexus-owner-device-keys";
const IDB_STORE = "keys";
const IDB_VERSION = 1;

export type OwnerAuthKind = "ed25519" | "webauthn_es256";
export type OwnerDeviceKind = "phone" | "browser" | "desktop";

export interface SavedOwnerDevice {
  deviceId: string;
  label: string;
  deviceKind: OwnerDeviceKind;
  authKind: OwnerAuthKind;
  nodeId: string;
  keyEpoch: number;
  publicKeyFingerprint: string;
  credentialId?: string;
  localKeyId?: string;
}

export interface ParsedPairingInput {
  pairingCode: string;
  nodeId?: string;
  keyEpoch?: number;
  confirmationCode?: string;
  publicUrl?: string | null;
  webAuthnRpId?: string | null;
}

export interface DeviceAuthInfoResponse {
  nodeId: string;
  keyEpoch: number;
  remoteAccessEnabled: boolean;
  webAuthnRpId?: string | null;
  ownerEnrolled?: boolean;
  ownerName?: string | null;
  directLoopback?: boolean;
  principalType?: string | null;
}

export interface ClaimEnrollmentResult {
  enrollmentId: string;
  confirmationCode: string;
  expiresAt: number;
  publicKeyFingerprint: string;
  nodeId: string;
  keyEpoch?: number;
  authKind: OwnerAuthKind;
  label: string;
  deviceKind: OwnerDeviceKind;
  localKeyId?: string;
  credentialId?: string;
}

export interface EnrollmentStatusResponse {
  status: "pending_approval" | "approved" | "refused" | "expired";
  enrollmentId: string;
  expiresAt: number;
  deviceId?: string;
  keyEpoch?: number;
  nodeId?: string;
}

export interface VerifyDeviceSessionResponse {
  sessionId: string;
  deviceId: string;
  role?: "owner" | "device";
  ownerName?: string | null;
  keyEpoch: number;
  policyRevision: number;
  expiresAt: number;
  scopes: DeviceScope[];
}

export interface DeviceKeyStore {
  put(keyId: string, pair: CryptoKeyPair): Promise<void>;
  get(keyId: string): Promise<CryptoKeyPair | null>;
  delete(keyId: string): Promise<void>;
}

export type AuthRevokedReason = "device_revoked" | "remote_access_disabled";

let authRevokedHandler: ((reason: AuthRevokedReason) => void) | null = null;

export function registerAuthRevokedHandler(
  handler: ((reason: AuthRevokedReason) => void) | null,
): () => void {
  authRevokedHandler = handler;
  return () => {
    if (authRevokedHandler === handler) {
      authRevokedHandler = null;
    }
  };
}

export function normalizeAuthRevokedReason(rawReason?: string): AuthRevokedReason {
  if (rawReason === "remote_access_disabled") return "remote_access_disabled";
  return "device_revoked";
}

export function notifyAuthRevoked(rawReason?: string): void {
  const reason = normalizeAuthRevokedReason(rawReason);
  if (authRevokedHandler) {
    authRevokedHandler(reason);
    return;
  }
  if (typeof window !== "undefined") {
    try {
      window.location.assign(`/login?reason=${encodeURIComponent(reason)}`);
    } catch {
      // Ignore navigation failures in non-browser test environments.
    }
  }
}

function openKeyDb(): Promise<IDBDatabase> {
  if (typeof indexedDB === "undefined") {
    return Promise.reject(new Error("IndexedDB is unavailable in this browser"));
  }
  return new Promise((resolve, reject) => {
    const req = indexedDB.open(IDB_NAME, IDB_VERSION);
    req.onupgradeneeded = () => {
      const db = req.result;
      if (!db.objectStoreNames.contains(IDB_STORE)) {
        db.createObjectStore(IDB_STORE);
      }
    };
    req.onsuccess = () => resolve(req.result);
    req.onerror = () => reject(req.error ?? new Error("Failed to open IndexedDB key store"));
  });
}

export const indexedDbDeviceKeyStore: DeviceKeyStore = {
  async put(keyId: string, pair: CryptoKeyPair): Promise<void> {
    const db = await openKeyDb();
    try {
      await new Promise<void>((resolve, reject) => {
        const tx = db.transaction(IDB_STORE, "readwrite");
        tx.objectStore(IDB_STORE).put(pair, keyId);
        tx.oncomplete = () => resolve();
        tx.onerror = () => reject(tx.error ?? new Error("Failed to persist device key pair"));
      });
    } finally {
      db.close();
    }
  },
  async get(keyId: string): Promise<CryptoKeyPair | null> {
    const db = await openKeyDb();
    try {
      return await new Promise<CryptoKeyPair | null>((resolve, reject) => {
        const tx = db.transaction(IDB_STORE, "readonly");
        const req = tx.objectStore(IDB_STORE).get(keyId);
        req.onsuccess = () => resolve((req.result as CryptoKeyPair | undefined) ?? null);
        req.onerror = () => reject(req.error ?? new Error("Failed to read device key pair"));
      });
    } finally {
      db.close();
    }
  },
  async delete(keyId: string): Promise<void> {
    if (typeof indexedDB === "undefined") return;
    const db = await openKeyDb();
    try {
      await new Promise<void>((resolve, reject) => {
        const tx = db.transaction(IDB_STORE, "readwrite");
        tx.objectStore(IDB_STORE).delete(keyId);
        tx.oncomplete = () => resolve();
        tx.onerror = () => reject(tx.error ?? new Error("Failed to delete device key pair"));
      });
    } finally {
      db.close();
    }
  },
};

function toBase64(bytes: Uint8Array): string {
  let binary = "";
  for (let i = 0; i < bytes.length; i++) {
    binary += String.fromCharCode(bytes[i]!);
  }
  return btoa(binary);
}

function toBase64Url(bytes: Uint8Array): string {
  return toBase64(bytes).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}

function fromBase64Url(value: string): Uint8Array {
  const normalized = value.replace(/-/g, "+").replace(/_/g, "/");
  const pad = normalized.length % 4;
  const padded = pad === 0 ? normalized : normalized + "=".repeat(4 - pad);
  const binary = atob(padded);
  const out = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i++) {
    out[i] = binary.charCodeAt(i);
  }
  return out;
}

async function sha256Bytes(data: Uint8Array): Promise<Uint8Array> {
  const buf = data.buffer.slice(data.byteOffset, data.byteOffset + data.byteLength) as ArrayBuffer;
  const digest = await crypto.subtle.digest("SHA-256", buf);
  return new Uint8Array(digest);
}

async function sha256Hex(data: Uint8Array): Promise<string> {
  const digest = await sha256Bytes(data);
  let hex = "";
  for (let i = 0; i < digest.length; i++) {
    hex += digest[i]!.toString(16).padStart(2, "0");
  }
  return hex;
}

export function detectBrowserDeviceLabel(): string {
  if (typeof navigator === "undefined") return "Browser";
  const ua = navigator.userAgent ?? "";
  let browser = "Browser";
  if (/Edg\//.test(ua)) browser = "Edge";
  else if (/Chrome\//.test(ua) && !/Chromium\//.test(ua)) browser = "Chrome";
  else if (/Firefox\//.test(ua)) browser = "Firefox";
  else if (/Safari\//.test(ua) && !/Chrome\//.test(ua)) browser = "Safari";

  let os = "";
  if (/iPhone|iPad|iPod/.test(ua)) os = "iOS";
  else if (/Android/.test(ua)) os = "Android";
  else if (/Mac OS X|Macintosh/.test(ua)) os = "macOS";
  else if (/Windows/.test(ua)) os = "Windows";
  else if (/Linux/.test(ua)) os = "Linux";

  return os ? `${browser} on ${os}` : browser;
}

export function loadSavedOwnerDevice(): SavedOwnerDevice | null {
  if (typeof window === "undefined") return null;
  try {
    const raw = window.localStorage.getItem(OWNER_DEVICE_STORAGE_KEY);
    if (!raw) return null;
    const parsed = JSON.parse(raw) as Partial<SavedOwnerDevice>;
    if (
      typeof parsed.deviceId !== "string" ||
      !parsed.deviceId ||
      typeof parsed.label !== "string" ||
      !parsed.label ||
      typeof parsed.nodeId !== "string" ||
      !parsed.nodeId ||
      typeof parsed.keyEpoch !== "number" ||
      typeof parsed.publicKeyFingerprint !== "string" ||
      (parsed.authKind !== "ed25519" && parsed.authKind !== "webauthn_es256")
    ) {
      return null;
    }
    return {
      deviceId: parsed.deviceId,
      label: parsed.label,
      deviceKind:
        parsed.deviceKind === "phone" || parsed.deviceKind === "desktop"
          ? parsed.deviceKind
          : "browser",
      authKind: parsed.authKind,
      nodeId: parsed.nodeId,
      keyEpoch: parsed.keyEpoch,
      publicKeyFingerprint: parsed.publicKeyFingerprint,
      ...(typeof parsed.credentialId === "string" && parsed.credentialId
        ? { credentialId: parsed.credentialId }
        : {}),
      ...(typeof parsed.localKeyId === "string" && parsed.localKeyId
        ? { localKeyId: parsed.localKeyId }
        : {}),
    };
  } catch {
    return null;
  }
}

export function saveOwnerDevice(device: SavedOwnerDevice): void {
  if (typeof window === "undefined") return;
  const nonSecret: SavedOwnerDevice = {
    deviceId: device.deviceId,
    label: device.label,
    deviceKind: device.deviceKind,
    authKind: device.authKind,
    nodeId: device.nodeId,
    keyEpoch: device.keyEpoch,
    publicKeyFingerprint: device.publicKeyFingerprint,
    ...(device.credentialId ? { credentialId: device.credentialId } : {}),
    ...(device.localKeyId ? { localKeyId: device.localKeyId } : {}),
  };
  window.localStorage.setItem(OWNER_DEVICE_STORAGE_KEY, JSON.stringify(nonSecret));
}

export function clearSavedOwnerDevice(): void {
  if (typeof window === "undefined") return;
  window.localStorage.removeItem(OWNER_DEVICE_STORAGE_KEY);
}

export async function forgetSavedOwnerDevice(
  keyStore: DeviceKeyStore = indexedDbDeviceKeyStore,
): Promise<void> {
  const existing = loadSavedOwnerDevice();
  clearSavedOwnerDevice();
  if (existing) {
    const keyIds = new Set([existing.localKeyId, existing.deviceId].filter(Boolean) as string[]);
    for (const keyId of keyIds) {
      await keyStore.delete(keyId).catch(() => undefined);
    }
  }
}

export function parsePairingInput(raw: string): ParsedPairingInput {
  const trimmed = raw.trim();
  if (!trimmed) {
    throw new Error("Enter a pairing code or paste a QR pairing payload.");
  }
  if (trimmed.startsWith("{")) {
    let parsed: Record<string, unknown>;
    try {
      parsed = JSON.parse(trimmed) as Record<string, unknown>;
    } catch {
      throw new Error("Invalid QR JSON payload.");
    }
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
      throw new Error("Invalid QR JSON payload.");
    }
    const pairingCode = typeof parsed.pairingCode === "string" ? parsed.pairingCode.trim() : "";
    if (!pairingCode) {
      throw new Error("QR payload is missing pairingCode.");
    }
    return {
      pairingCode,
      ...(typeof parsed.nodeId === "string" && parsed.nodeId.trim()
        ? { nodeId: parsed.nodeId.trim() }
        : {}),
      ...(typeof parsed.keyEpoch === "number" && Number.isFinite(parsed.keyEpoch)
        ? { keyEpoch: parsed.keyEpoch }
        : {}),
      ...(typeof parsed.confirmationCode === "string" && parsed.confirmationCode.trim()
        ? { confirmationCode: parsed.confirmationCode.trim() }
        : {}),
      ...(parsed.publicUrl === null || typeof parsed.publicUrl === "string"
        ? { publicUrl: parsed.publicUrl }
        : {}),
      ...(parsed.webAuthnRpId === null || typeof parsed.webAuthnRpId === "string"
        ? { webAuthnRpId: parsed.webAuthnRpId }
        : {}),
    };
  }
  return { pairingCode: trimmed };
}

export function isBrowserWebAuthnSupported(): boolean {
  return (
    typeof window !== "undefined" &&
    window.isSecureContext === true &&
    typeof navigator !== "undefined" &&
    typeof navigator.credentials?.create === "function" &&
    typeof navigator.credentials?.get === "function" &&
    typeof PublicKeyCredential !== "undefined"
  );
}

export function supportsWebAuthn(): boolean {
  return isBrowserWebAuthnSupported();
}

export class DeviceApiError extends Error {
  readonly status: number;
  readonly code?: string;

  constructor(message: string, status: number, code?: string) {
    super(message);
    this.name = "DeviceApiError";
    this.status = status;
    this.code = code;
  }
}

export function formatDeviceAuthErrorMessage(
  codeOrMessage: string | undefined,
  fallback: string,
): string {
  const raw = (codeOrMessage ?? "").trim();
  if (!raw) return fallback;
  if (raw.includes("invalid_backup_state_flags")) {
    return "The passkey returned invalid backup flags (backed up without backup eligibility). Try pairing again.";
  }
  if (raw.includes("backup_eligible_credential_rejected")) {
    return "This passkey is backup-eligible (cloud-synced) and was rejected. Pair a device-bound hardware passkey instead.";
  }
  if (raw.includes("backed_up_credential_rejected")) {
    return "This passkey is backed up/synced and was rejected. Use a non-synced hardware-bound passkey.";
  }
  if (raw.includes("user_presence_required")) {
    return "Passkey prompt did not confirm user presence. Try again.";
  }
  if (raw.includes("user_verification_required")) {
    return "User verification (Touch ID, Face ID, Windows Hello, or device PIN) is required.";
  }
  if (raw.includes("browser_webauthn_required")) {
    return "Browsers must pair using a WebAuthn passkey.";
  }
  if (raw.includes("missing_webauthn_assertion")) {
    return "A WebAuthn passkey assertion is required.";
  }
  if (raw.includes("invalid_pairing_code")) {
    return "Invalid pairing code. Generate a new code on your Nexus host and try again.";
  }
  if (raw.includes("pairing_code_already_used")) {
    return "This pairing code has already been used. Generate a new code on your Nexus host.";
  }
  if (raw.includes("pairing_code_expired")) {
    return "This pairing code has expired. Generate a new code on your Nexus host.";
  }
  if (raw.includes("enrollment_expired")) {
    return "This pairing request expired before approval. Generate a new pairing code and try again.";
  }
  if (raw.includes("enrollment_not_found")) {
    return "Pairing request was not found or is no longer active. Start pairing again.";
  }
  if (raw.includes("remote_access_disabled")) {
    return "Remote access is disabled on this node.";
  }
  if (raw.includes("device_not_active") || raw.includes("device_revoked")) {
    return "This device was revoked or is no longer active. Forget this device and pair again.";
  }
  if (raw.includes("challenge_expired")) {
    return "Sign-in challenge expired. Try signing in again.";
  }
  if (raw.includes("challenge_already_used") || raw.includes("invalid_challenge")) {
    return "Sign-in challenge is no longer valid. Try signing in again.";
  }
  if (raw.includes("key_epoch_mismatch")) {
    return "This host rotated its signing key. Forget this saved device and pair again.";
  }
  if (raw.includes("origin_not_allowed") || raw.includes("rpid_hash_mismatch")) {
    return "Passkey origin or domain did not match this host's allowed remote URL.";
  }
  if (raw.includes("invalid_proof_of_possession") || raw.includes("invalid_signature")) {
    return "Passkey signature verification failed. Forget this device and pair again if the problem persists.";
  }
  return raw;
}

async function readApiError(res: Response, fallback: string): Promise<DeviceApiError> {
  const rawText = await res.text().catch(() => "");
  const trimmed = rawText.trim();
  if (trimmed) {
    let body: { error?: string | { code?: string; message?: string }; message?: string } | null = null;
    try {
      const parsed = JSON.parse(trimmed);
      if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
        body = parsed as { error?: string | { code?: string; message?: string }; message?: string };
      }
    } catch {
      body = null;
    }
    if (body) {
      if (typeof body.error === "string" && body.error.trim()) {
        return new DeviceApiError(formatDeviceAuthErrorMessage(body.error, fallback), res.status, body.error.trim());
      }
      if (body.error && typeof body.error === "object") {
        const code = typeof body.error.code === "string" ? body.error.code : undefined;
        const msg = typeof body.error.message === "string" ? body.error.message : "";
        if (code) {
          const formatted = formatDeviceAuthErrorMessage(code, "");
          if (formatted && formatted !== code) {
            return new DeviceApiError(formatted, res.status, code);
          }
        }
        if (msg) {
          return new DeviceApiError(formatDeviceAuthErrorMessage(msg, fallback), res.status, code);
        }
      }
      if (typeof body.message === "string" && body.message.trim()) {
        return new DeviceApiError(formatDeviceAuthErrorMessage(body.message, fallback), res.status);
      }
    }
    if (res.status === 502 || res.status === 503 || res.status === 504) {
      const detail = !trimmed.startsWith("<") && trimmed.length <= 160 ? `: ${trimmed}` : "";
      return new DeviceApiError(
        `Gateway or relay tunnel is unreachable (HTTP ${res.status})${detail}. Check that the host node is online and try again.`,
        res.status,
      );
    }
    if (!trimmed.startsWith("<")) {
      const snippet = trimmed.length > 160 ? `${trimmed.slice(0, 157)}...` : trimmed;
      return new DeviceApiError(`${fallback}: ${snippet}`, res.status);
    }
  }
  if (res.status === 502 || res.status === 503 || res.status === 504) {
    return new DeviceApiError(
      `Gateway or relay tunnel is unreachable (HTTP ${res.status}). Check that the host node is online and try again.`,
      res.status,
    );
  }
  return new DeviceApiError(fallback, res.status);
}

async function performFetch(
  fetchImpl: typeof gatewayFetch,
  input: string,
  init?: RequestInit,
): Promise<Response> {
  try {
    return await fetchImpl(input, init);
  } catch (err) {
    if (
      err instanceof TypeError ||
      (err instanceof Error &&
        (err.name === "AbortError" ||
          err.name === "NetworkError" ||
          /failed to fetch|load failed|networkerror|network request failed|econnrefused|enotfound|etimedout/i.test(
            err.message,
          )))
    ) {
      throw new Error(
        "Network error reaching the host. Check your connection or relay tunnel and try again.",
      );
    }
    throw err;
  }
}

async function readJsonResponse<T>(res: Response, context: string): Promise<T> {
  const rawText = await res.text().catch(() => "");
  try {
    return JSON.parse(rawText) as T;
  } catch {
    throw new DeviceApiError(
      `Received an invalid (non-JSON) response from the gateway or relay during ${context}.`,
      res.status,
    );
  }
}

function assertBrowserWebAuthnSupported(): void {
  if (isBrowserWebAuthnSupported()) return;
  if (typeof window !== "undefined" && window.isSecureContext === false) {
    throw new Error(
      "WebAuthn passkeys are required and only work over HTTPS (or localhost). Open this page over HTTPS and try again.",
    );
  }
  throw new Error(
    "WebAuthn passkeys are required, but this browser does not support PublicKeyCredential.",
  );
}

function formatWebAuthnError(error: unknown, phase: "create" | "get"): Error {
  const errName =
    error && typeof error === "object" && "name" in error && typeof error.name === "string"
      ? error.name
      : "";
  const errMsg =
    error && typeof error === "object" && "message" in error && typeof error.message === "string"
      ? error.message.trim()
      : "";
  if (errName === "NotAllowedError" || errName === "AbortError") {
    return new Error(
      phase === "create"
        ? "Passkey prompt was cancelled or timed out. Try pairing again and approve the passkey prompt on your device."
        : "Passkey prompt was cancelled or timed out. Try signing in again and approve the passkey prompt.",
    );
  }
  if (errName === "SecurityError") {
    return new Error(
      "Passkeys require a valid HTTPS origin matching this host. Check the URL (HTTPS is required) and try again.",
    );
  }
  if (errName === "InvalidStateError") {
    return new Error(
      "A passkey for this credential is already registered on this authenticator. Try signing in or use another passkey.",
    );
  }
  if (errName === "NotSupportedError") {
    return new Error("This browser or authenticator does not support ES256 (P-256) passkeys.");
  }
  if (error instanceof Error && errMsg) {
    return new Error(`Passkey prompt failed: ${errMsg}`);
  }
  return new Error(
    phase === "create"
      ? "Passkey registration failed. Try again."
      : "Passkey sign-in failed. Try again.",
  );
}

export async function fetchDeviceAuthInfo(
  fetchImpl: typeof gatewayFetch = gatewayFetch,
): Promise<DeviceAuthInfoResponse> {
  const res = await performFetch(fetchImpl, "/api/v1/device-auth/info", {
    method: "GET",
    headers: { accept: "application/json" },
  });
  if (!res.ok) {
    throw await readApiError(res, `Failed to load node device info (HTTP ${res.status})`);
  }
  return await readJsonResponse<DeviceAuthInfoResponse>(res, "device info check");
}

function buildAssertionPayload(assertionCred: PublicKeyCredential) {
  const response = assertionCred.response as AuthenticatorAssertionResponse;
  return {
    authenticatorDataB64: toBase64Url(new Uint8Array(response.authenticatorData)),
    clientDataJSONB64: toBase64Url(new Uint8Array(response.clientDataJSON)),
    signatureB64: toBase64Url(new Uint8Array(response.signature)),
    type: "webauthn.get" as const,
  };
}

function bufferSourceOf(bytes: Uint8Array): ArrayBuffer {
  return bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength) as ArrayBuffer;
}

export async function claimDeviceEnrollment(params: {
  pairingInput: string;
  label: string;
  keyStore?: DeviceKeyStore;
  fetchImpl?: typeof gatewayFetch;
}): Promise<ClaimEnrollmentResult> {
  const fetchImpl = params.fetchImpl ?? gatewayFetch;
  const parsed = parsePairingInput(params.pairingInput);
  const label = params.label.trim() || detectBrowserDeviceLabel();

  assertBrowserWebAuthnSupported();

  let nodeId = parsed.nodeId;
  let keyEpoch = parsed.keyEpoch;
  let webAuthnRpId = parsed.webAuthnRpId;
  if (!nodeId || webAuthnRpId === undefined) {
    const info = await fetchDeviceAuthInfo(fetchImpl);
    if (!info.remoteAccessEnabled) {
      throw new Error("Remote access is disabled on this node.");
    }
    nodeId = nodeId ?? info.nodeId;
    keyEpoch = keyEpoch ?? info.keyEpoch;
    webAuthnRpId = webAuthnRpId !== undefined ? webAuthnRpId : info.webAuthnRpId;
  }

  const rpId =
    webAuthnRpId?.trim() || (typeof window !== "undefined" ? window.location.hostname : "localhost");
  const createChallenge = crypto.getRandomValues(new Uint8Array(32));
  const userId = crypto.getRandomValues(new Uint8Array(16));
  let created: PublicKeyCredential | null;
  try {
    created = (await navigator.credentials.create({
      publicKey: {
        challenge: bufferSourceOf(createChallenge),
        rp: { name: "Nexus Gateway", id: rpId },
        user: { id: bufferSourceOf(userId), name: label, displayName: label },
        pubKeyCredParams: [{ type: "public-key", alg: -7 }],
        authenticatorSelection: {
          residentKey: "preferred",
          userVerification: "required",
        },
        timeout: 60_000,
      },
    })) as PublicKeyCredential | null;
  } catch (error) {
    throw formatWebAuthnError(error, "create");
  }
  if (!created) {
    throw new Error("Passkey registration was cancelled.");
  }
  const attest = created.response as AuthenticatorAttestationResponse;
  const spkiBuf = typeof attest.getPublicKey === "function" ? attest.getPublicKey() : null;
  if (!spkiBuf) {
    throw new Error("Browser passkey did not return an SPKI public key.");
  }
  const spkiBytes = new Uint8Array(spkiBuf);
  const publicKeySpkiB64 = toBase64(spkiBytes);
  const publicKeyFingerprint = await sha256Hex(spkiBytes);
  const credentialId = toBase64Url(new Uint8Array(created.rawId));

  const canonicalPayload = new TextEncoder().encode(
    `nexus-device-enroll-v1|${nodeId}|${parsed.pairingCode}|${publicKeyFingerprint}`,
  );
  const proofChallenge = await sha256Bytes(canonicalPayload);
  let assertion: PublicKeyCredential | null;
  try {
    assertion = (await navigator.credentials.get({
      publicKey: {
        challenge: bufferSourceOf(proofChallenge),
        rpId,
        allowCredentials: [{ id: created.rawId, type: "public-key" }],
        userVerification: "required",
        timeout: 60_000,
      },
    })) as PublicKeyCredential | null;
  } catch (error) {
    throw formatWebAuthnError(error, "get");
  }
  if (!assertion) {
    throw new Error("Passkey proof-of-possession signature was cancelled.");
  }

  const res = await performFetch(fetchImpl, "/api/v1/device-auth/enroll/claim", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      pairingCode: parsed.pairingCode,
      label,
      deviceKind: "browser",
      authKind: "webauthn_es256",
      publicKeySpkiB64,
      credentialId,
      proofAssertion: buildAssertionPayload(assertion),
    }),
  });
  if (!res.ok) {
    throw await readApiError(res, `Device pairing claim failed (HTTP ${res.status})`);
  }
  const claimed = await readJsonResponse<{
    enrollmentId: string;
    confirmationCode: string;
    expiresAt: number;
  }>(res, "enrollment claim");
  return {
    ...claimed,
    publicKeyFingerprint,
    nodeId,
    ...(keyEpoch !== undefined ? { keyEpoch } : {}),
    authKind: "webauthn_es256",
    label,
    deviceKind: "browser",
    credentialId,
  };
}

export async function pollEnrollmentStatus(params: {
  enrollmentId: string;
  publicKeyFingerprint: string;
  fetchImpl?: typeof gatewayFetch;
}): Promise<EnrollmentStatusResponse> {
  const fetchImpl = params.fetchImpl ?? gatewayFetch;
  const res = await performFetch(fetchImpl, "/api/v1/device-auth/enroll/status", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      enrollmentId: params.enrollmentId,
      publicKeyFingerprint: params.publicKeyFingerprint,
    }),
  });
  if (!res.ok) {
    throw await readApiError(res, `Enrollment status check failed (HTTP ${res.status})`);
  }
  return await readJsonResponse<EnrollmentStatusResponse>(res, "enrollment status check");
}

export async function signInRegisteredDevice(
  deviceId: string,
  options?: {
    device?: SavedOwnerDevice;
    keyStore?: DeviceKeyStore;
    fetchImpl?: typeof gatewayFetch;
  },
): Promise<VerifyDeviceSessionResponse> {
  const fetchImpl = options?.fetchImpl ?? gatewayFetch;
  const saved = options?.device ?? loadSavedOwnerDevice();
  if (!saved || saved.deviceId !== deviceId) {
    throw new Error("No matching saved device credentials were found in this browser.");
  }
  if (saved.authKind !== "webauthn_es256") {
    throw new Error(
      "Legacy browser Ed25519 keys are no longer supported. Forget this saved device and re-pair with a WebAuthn passkey.",
    );
  }
  assertBrowserWebAuthnSupported();

  const chRes = await performFetch(fetchImpl, "/api/v1/device-auth/challenge", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ deviceId }),
  });
  if (!chRes.ok) {
    throw await readApiError(chRes, `Device sign-in challenge failed (HTTP ${chRes.status})`);
  }
  const challenge = await readJsonResponse<{
    challengeId: string;
    challengeB64: string;
    deviceId: string;
    nodeId: string;
    keyEpoch: number;
    expiresAt: number;
    webAuthnRpId?: string | null;
  }>(chRes, "sign-in challenge");

  const rpId =
    challenge.webAuthnRpId?.trim() ||
    (typeof window !== "undefined" ? window.location.hostname : "localhost");
  const challengeBytes = fromBase64Url(challenge.challengeB64);
  let assertion: PublicKeyCredential | null;
  try {
    assertion = (await navigator.credentials.get({
      publicKey: {
        challenge: bufferSourceOf(challengeBytes),
        rpId,
        ...(saved.credentialId
          ? { allowCredentials: [{ id: bufferSourceOf(fromBase64Url(saved.credentialId)), type: "public-key" }] }
          : {}),
        userVerification: "required",
        timeout: 60_000,
      },
    })) as PublicKeyCredential | null;
  } catch (error) {
    throw formatWebAuthnError(error, "get");
  }
  if (!assertion) {
    throw new Error("Passkey sign-in was cancelled.");
  }
  const verifyBody: Record<string, unknown> = {
    deviceId,
    challengeId: challenge.challengeId,
    keyEpoch: challenge.keyEpoch,
    assertion: buildAssertionPayload(assertion),
  };

  const verifyRes = await performFetch(fetchImpl, "/api/v1/device-auth/verify", {
    method: "POST",
    headers: { "content-type": "application/json" },
    credentials: "include",
    body: JSON.stringify(verifyBody),
  });
  if (!verifyRes.ok) {
    throw await readApiError(verifyRes, `Device sign-in verification failed (HTTP ${verifyRes.status})`);
  }
  const verified = await readJsonResponse<VerifyDeviceSessionResponse>(verifyRes, "sign-in verification");
  saveOwnerDevice({
    ...saved,
    nodeId: challenge.nodeId,
    keyEpoch: verified.keyEpoch,
  });
  return verified;
}

function resolveBrowserRpId(
  preferredRpId: string | null | undefined,
  fallbackRpId?: string | null,
): string {
  const host =
    typeof window !== "undefined"
      ? window.location.hostname.replace(/\.+$/, "").toLowerCase()
      : "";
  for (const raw of [preferredRpId, fallbackRpId]) {
    const candidate = raw?.trim().replace(/\.+$/, "").toLowerCase();
    if (!candidate) continue;
    if (!host || host === candidate || host.endsWith(`.${candidate}`)) {
      return candidate;
    }
  }
  return host || "localhost";
}

export async function signUpOwnerPasskey(params: {
  ownerName: string;
  label?: string;
  rpId?: string | null;
  fetchImpl?: typeof gatewayFetch;
}): Promise<VerifyDeviceSessionResponse> {
  const fetchImpl = params.fetchImpl ?? gatewayFetch;
  const ownerName = params.ownerName.trim();
  if (!ownerName) {
    throw new Error("Enter your name to claim this workspace.");
  }
  const label = params.label?.trim() || `${ownerName}'s ${detectBrowserDeviceLabel()}`;
  assertBrowserWebAuthnSupported();

  const chRes = await performFetch(fetchImpl, "/api/v1/devices/owner/challenge", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ ownerName, label }),
  });
  if (!chRes.ok) {
    throw await readApiError(chRes, `Owner passkey setup failed (HTTP ${chRes.status})`);
  }
  const chg = await readJsonResponse<{
    challengeId: string;
    challengeB64: string;
    nodeId: string;
    keyEpoch: number;
    rpId?: string | null;
  }>(chRes, "owner registration challenge");

  const rpId = resolveBrowserRpId(params.rpId, chg.rpId);
  const challengeBytes = fromBase64Url(chg.challengeB64);
  const userId = crypto.getRandomValues(new Uint8Array(16));
  let created: PublicKeyCredential | null;
  try {
    created = (await navigator.credentials.create({
      publicKey: {
        challenge: bufferSourceOf(challengeBytes),
        rp: { name: "Nexus Gateway", id: rpId },
        user: { id: bufferSourceOf(userId), name: ownerName, displayName: ownerName },
        pubKeyCredParams: [{ type: "public-key", alg: -7 }],
        authenticatorSelection: {
          residentKey: "required",
          userVerification: "required",
        },
        timeout: 60_000,
      },
    })) as PublicKeyCredential | null;
  } catch (error) {
    throw formatWebAuthnError(error, "create");
  }
  if (!created) {
    throw new Error("Passkey creation was cancelled.");
  }
  const attest = created.response as AuthenticatorAttestationResponse;
  const spkiBuf = typeof attest.getPublicKey === "function" ? attest.getPublicKey() : null;
  if (!spkiBuf) {
    throw new Error("Browser passkey did not return an SPKI public key.");
  }
  const spkiBytes = new Uint8Array(spkiBuf);
  const publicKeySpkiB64 = toBase64(spkiBytes);
  const publicKeyFingerprint = await sha256Hex(spkiBytes);
  const credentialId = toBase64Url(new Uint8Array(created.rawId));

  let assertion: PublicKeyCredential | null;
  try {
    assertion = (await navigator.credentials.get({
      publicKey: {
        challenge: bufferSourceOf(challengeBytes),
        rpId,
        allowCredentials: [{ id: created.rawId, type: "public-key" }],
        userVerification: "required",
        timeout: 60_000,
      },
    })) as PublicKeyCredential | null;
  } catch (error) {
    throw formatWebAuthnError(error, "get");
  }
  if (!assertion) {
    throw new Error("Passkey confirmation was cancelled.");
  }
  const assertionPayload = buildAssertionPayload(assertion);
  const res = await performFetch(fetchImpl, "/api/v1/devices/owner/register", {
    method: "POST",
    headers: { "content-type": "application/json" },
    credentials: "include",
    body: JSON.stringify({
      challengeId: chg.challengeId,
      ownerName,
      label,
      deviceKind: "browser",
      authKind: "webauthn_es256",
      publicKeySpkiB64,
      credentialId,
      proofAssertion: assertionPayload,
    }),
  });
  if (!res.ok) {
    throw await readApiError(res, `Owner passkey registration failed (HTTP ${res.status})`);
  }
  const reg = await readJsonResponse<{
    device: { deviceId: string; keyEpoch: number; ownerName?: string | null };
    sessionId: string;
    expiresAt: number;
  }>(res, "owner passkey registration");
  saveOwnerDevice({
    deviceId: reg.device.deviceId,
    label: ownerName,
    deviceKind: "browser",
    authKind: "webauthn_es256",
    nodeId: chg.nodeId,
    keyEpoch: reg.device.keyEpoch,
    publicKeyFingerprint,
    credentialId,
  });
  return {
    sessionId: reg.sessionId,
    deviceId: reg.device.deviceId,
    role: "owner",
    ownerName: reg.device.ownerName ?? ownerName,
    keyEpoch: reg.device.keyEpoch,
    policyRevision: 1,
    expiresAt: reg.expiresAt,
    scopes: ["read", "message", "operate"],
  };
}

type OwnerOptions = {
  rpId?: string | null;
  fetchImpl?: typeof gatewayFetch;
};
type PhoneOptions = { android: { codeChallenge: string; state: string } };

export function signInDiscoverableOwner(options?: OwnerOptions) {
  return verifyOwner<VerifyDeviceSessionResponse>(options);
}

export async function signInAndroidOwner(options: OwnerOptions & PhoneOptions) {
  const result = await verifyOwner<{ code: string; state: string }>(options);
  if (result.state !== options.android.state || typeof result.code !== "string" ||
      !/^[A-Za-z0-9_-]{43}$/.test(result.code)) {
    throw new Error("Could not confirm the sign-in request. Start again from Lens.");
  }
  return result;
}

async function verifyOwner<T>(options?: OwnerOptions & Partial<PhoneOptions>): Promise<T> {
  const fetchImpl = options?.fetchImpl ?? gatewayFetch;
  assertBrowserWebAuthnSupported();

  const chRes = await performFetch(fetchImpl, "/api/v1/device-auth/challenge", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ role: "owner", android: options?.android }),
  });
  if (!chRes.ok) {
    throw await readApiError(chRes, `Passkey sign-in challenge failed (HTTP ${chRes.status})`);
  }
  const challenge = await readJsonResponse<{
    challengeId: string;
    challengeB64: string;
    nodeId: string;
    keyEpoch: number;
    webAuthnRpId?: string | null;
  }>(chRes, "discoverable owner sign-in challenge");

  const rpId =
    options?.rpId?.trim() ||
    challenge.webAuthnRpId?.trim() ||
    (typeof window !== "undefined" ? window.location.hostname : "localhost");
  const challengeBytes = fromBase64Url(challenge.challengeB64);
  let assertion: PublicKeyCredential | null;
  try {
    assertion = (await navigator.credentials.get({
      publicKey: {
        challenge: bufferSourceOf(challengeBytes),
        rpId,
        userVerification: "required",
        timeout: 60_000,
      },
    })) as PublicKeyCredential | null;
  } catch (error) {
    throw formatWebAuthnError(error, "get");
  }
  if (!assertion) {
    throw new Error("Passkey sign-in was cancelled.");
  }
  const credentialId = toBase64Url(new Uint8Array(assertion.rawId));
  const verifyRes = await performFetch(fetchImpl, "/api/v1/device-auth/verify", {
    method: "POST",
    headers: { "content-type": "application/json" },
    credentials: "include",
    body: JSON.stringify({
      android: options?.android,
      credentialId,
      challengeId: challenge.challengeId,
      keyEpoch: challenge.keyEpoch,
      assertion: buildAssertionPayload(assertion),
    }),
  });
  if (!verifyRes.ok) {
    throw await readApiError(verifyRes, `Passkey sign-in failed (HTTP ${verifyRes.status})`);
  }
  return readJsonResponse<T>(verifyRes, "discoverable owner verify");
}

export async function logoutDeviceSession(
  fetchImpl: typeof gatewayFetch = gatewayFetch,
): Promise<void> {
  const res = await performFetch(fetchImpl, "/api/v1/device-auth/logout", {
    method: "POST",
    credentials: "include",
  });
  if (!res.ok && res.status !== 401) {
    throw await readApiError(res, `Device sign-out failed (HTTP ${res.status})`);
  }
}

export function hasDeviceScope(
  whoami: Pick<WhoamiRow, "devicePrincipal"> | null | undefined,
  scope: DeviceScope,
): boolean {
  if (!whoami) return false;
  if (!whoami.devicePrincipal) return true;
  return whoami.devicePrincipal.scopes.includes(scope);
}

export function formatDeviceScopeBadge(
  scopes: readonly DeviceScope[] | undefined,
): "Read-only" | "Message" | "Operate" {
  if (scopes?.includes("operate")) return "Operate";
  if (scopes?.includes("message")) return "Message";
  return "Read-only";
}

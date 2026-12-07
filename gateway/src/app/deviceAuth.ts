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
}

export interface DeviceAuthInfoResponse {
  nodeId: string;
  keyEpoch: number;
  remoteAccessEnabled: boolean;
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
    };
  }
  return { pairingCode: trimmed };
}

export async function supportsWebCryptoEd25519(): Promise<boolean> {
  if (typeof crypto === "undefined" || !crypto.subtle) return false;
  try {
    const pair = await crypto.subtle.generateKey({ name: "Ed25519" }, false, ["sign", "verify"]);
    return Boolean(pair && "privateKey" in pair && "publicKey" in pair);
  } catch {
    return false;
  }
}

export function supportsWebAuthn(): boolean {
  return (
    typeof navigator !== "undefined" &&
    typeof navigator.credentials?.create === "function" &&
    typeof navigator.credentials?.get === "function"
  );
}

async function readApiError(res: Response, fallback: string): Promise<string> {
  const body = (await res.json().catch(() => null)) as
    | { error?: string | { code?: string; message?: string }; message?: string }
    | null;
  if (!body) return fallback;
  if (typeof body.error === "string" && body.error.trim()) return body.error;
  if (body.error && typeof body.error === "object" && typeof body.error.message === "string") {
    return body.error.message;
  }
  if (typeof body.message === "string" && body.message.trim()) return body.message;
  return fallback;
}

export async function fetchDeviceAuthInfo(
  fetchImpl: typeof gatewayFetch = gatewayFetch,
): Promise<DeviceAuthInfoResponse> {
  const res = await fetchImpl("/api/v1/device-auth/info", {
    method: "GET",
    headers: { accept: "application/json" },
  });
  if (!res.ok) {
    throw new Error(await readApiError(res, `Failed to load node device info (HTTP ${res.status})`));
  }
  return (await res.json()) as DeviceAuthInfoResponse;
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
  preferWebAuthn?: boolean;
  keyStore?: DeviceKeyStore;
  fetchImpl?: typeof gatewayFetch;
}): Promise<ClaimEnrollmentResult> {
  const fetchImpl = params.fetchImpl ?? gatewayFetch;
  const keyStore = params.keyStore ?? indexedDbDeviceKeyStore;
  const parsed = parsePairingInput(params.pairingInput);
  const label = params.label.trim() || detectBrowserDeviceLabel();

  let nodeId = parsed.nodeId;
  let keyEpoch = parsed.keyEpoch;
  if (!nodeId) {
    const info = await fetchDeviceAuthInfo(fetchImpl);
    if (!info.remoteAccessEnabled) {
      throw new Error("Remote access is disabled on this node.");
    }
    nodeId = info.nodeId;
    keyEpoch = info.keyEpoch;
  }

  const useWebAuthn = params.preferWebAuthn
    ? true
    : !(await supportsWebCryptoEd25519());

  if (useWebAuthn) {
    if (!supportsWebAuthn()) {
      throw new Error("WebAuthn passkeys are not available in this browser.");
    }
    const rpId = typeof window !== "undefined" ? window.location.hostname : "localhost";
    const createChallenge = crypto.getRandomValues(new Uint8Array(32));
    const userId = crypto.getRandomValues(new Uint8Array(16));
    const created = (await navigator.credentials.create({
      publicKey: {
        challenge: bufferSourceOf(createChallenge),
        rp: { name: "Nexus Gateway", id: rpId },
        user: { id: bufferSourceOf(userId), name: label, displayName: label },
        pubKeyCredParams: [{ type: "public-key", alg: -7 }],
        authenticatorSelection: { userVerification: "preferred" },
        timeout: 60_000,
      },
    })) as PublicKeyCredential | null;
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
    const assertion = (await navigator.credentials.get({
      publicKey: {
        challenge: bufferSourceOf(proofChallenge),
        allowCredentials: [{ id: created.rawId, type: "public-key" }],
        userVerification: "preferred",
        timeout: 60_000,
      },
    })) as PublicKeyCredential | null;
    if (!assertion) {
      throw new Error("Passkey proof-of-possession signature was cancelled.");
    }

    const res = await fetchImpl("/api/v1/device-auth/enroll/claim", {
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
      throw new Error(await readApiError(res, `Device pairing claim failed (HTTP ${res.status})`));
    }
    const claimed = (await res.json()) as {
      enrollmentId: string;
      confirmationCode: string;
      expiresAt: number;
    };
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

  const pair = (await crypto.subtle.generateKey(
    { name: "Ed25519" },
    false,
    ["sign", "verify"],
  )) as CryptoKeyPair;
  const spkiBytes = new Uint8Array(await crypto.subtle.exportKey("spki", pair.publicKey));
  const publicKeySpkiB64 = toBase64(spkiBytes);
  const publicKeyFingerprint = await sha256Hex(spkiBytes);
  const localKeyId = `pending:${crypto.randomUUID()}`;
  await keyStore.put(localKeyId, pair);

  const canonicalPayload = new TextEncoder().encode(
    `nexus-device-enroll-v1|${nodeId}|${parsed.pairingCode}|${publicKeyFingerprint}`,
  );
  const sigBuf = await crypto.subtle.sign("Ed25519", pair.privateKey, bufferSourceOf(canonicalPayload));
  const proofSignatureB64 = toBase64Url(new Uint8Array(sigBuf));

  const res = await fetchImpl("/api/v1/device-auth/enroll/claim", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      pairingCode: parsed.pairingCode,
      label,
      deviceKind: "browser",
      authKind: "ed25519",
      publicKeySpkiB64,
      proofSignatureB64,
    }),
  });
  if (!res.ok) {
    await keyStore.delete(localKeyId).catch(() => undefined);
    throw new Error(await readApiError(res, `Device pairing claim failed (HTTP ${res.status})`));
  }
  const claimed = (await res.json()) as {
    enrollmentId: string;
    confirmationCode: string;
    expiresAt: number;
  };
  return {
    ...claimed,
    publicKeyFingerprint,
    nodeId,
    ...(keyEpoch !== undefined ? { keyEpoch } : {}),
    authKind: "ed25519",
    label,
    deviceKind: "browser",
    localKeyId,
  };
}

export async function pollEnrollmentStatus(params: {
  enrollmentId: string;
  publicKeyFingerprint: string;
  fetchImpl?: typeof gatewayFetch;
}): Promise<EnrollmentStatusResponse> {
  const fetchImpl = params.fetchImpl ?? gatewayFetch;
  const res = await fetchImpl("/api/v1/device-auth/enroll/status", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      enrollmentId: params.enrollmentId,
      publicKeyFingerprint: params.publicKeyFingerprint,
    }),
  });
  if (!res.ok) {
    throw new Error(await readApiError(res, `Enrollment status check failed (HTTP ${res.status})`));
  }
  return (await res.json()) as EnrollmentStatusResponse;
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
  const keyStore = options?.keyStore ?? indexedDbDeviceKeyStore;
  const saved = options?.device ?? loadSavedOwnerDevice();
  if (!saved || saved.deviceId !== deviceId) {
    throw new Error("No matching saved device credentials were found in this browser.");
  }

  const chRes = await fetchImpl("/api/v1/device-auth/challenge", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ deviceId }),
  });
  if (!chRes.ok) {
    throw new Error(await readApiError(chRes, `Device sign-in challenge failed (HTTP ${chRes.status})`));
  }
  const challenge = (await chRes.json()) as {
    challengeId: string;
    challengeB64: string;
    deviceId: string;
    nodeId: string;
    keyEpoch: number;
    expiresAt: number;
  };

  let verifyBody: Record<string, unknown>;
  if (saved.authKind === "ed25519") {
    const keyId = saved.localKeyId ?? deviceId;
    const pair = (await keyStore.get(keyId)) ?? (keyId !== deviceId ? await keyStore.get(deviceId) : null);
    if (!pair) {
      throw new Error("Saved Ed25519 device key is missing from IndexedDB. Re-pair this browser.");
    }
    const canonicalPayload = new TextEncoder().encode(
      `nexus-device-auth-v1|${challenge.nodeId}|${deviceId}|${challenge.keyEpoch}|${challenge.challengeB64}`,
    );
    const sigBuf = await crypto.subtle.sign(
      "Ed25519",
      pair.privateKey,
      bufferSourceOf(canonicalPayload),
    );
    verifyBody = {
      deviceId,
      challengeId: challenge.challengeId,
      keyEpoch: challenge.keyEpoch,
      signatureB64: toBase64Url(new Uint8Array(sigBuf)),
    };
  } else {
    if (!supportsWebAuthn()) {
      throw new Error("WebAuthn passkeys are unavailable in this browser.");
    }
    const challengeBytes = fromBase64Url(challenge.challengeB64);
    const assertion = (await navigator.credentials.get({
      publicKey: {
        challenge: bufferSourceOf(challengeBytes),
        ...(saved.credentialId
          ? { allowCredentials: [{ id: bufferSourceOf(fromBase64Url(saved.credentialId)), type: "public-key" }] }
          : {}),
        userVerification: "preferred",
        timeout: 60_000,
      },
    })) as PublicKeyCredential | null;
    if (!assertion) {
      throw new Error("Passkey sign-in was cancelled.");
    }
    verifyBody = {
      deviceId,
      challengeId: challenge.challengeId,
      keyEpoch: challenge.keyEpoch,
      assertion: buildAssertionPayload(assertion),
    };
  }

  const verifyRes = await fetchImpl("/api/v1/device-auth/verify", {
    method: "POST",
    headers: { "content-type": "application/json" },
    credentials: "include",
    body: JSON.stringify(verifyBody),
  });
  if (!verifyRes.ok) {
    throw new Error(await readApiError(verifyRes, `Device sign-in verification failed (HTTP ${verifyRes.status})`));
  }
  const verified = (await verifyRes.json()) as VerifyDeviceSessionResponse;
  saveOwnerDevice({
    ...saved,
    nodeId: challenge.nodeId,
    keyEpoch: verified.keyEpoch,
  });
  return verified;
}

export async function logoutDeviceSession(
  fetchImpl: typeof gatewayFetch = gatewayFetch,
): Promise<void> {
  const res = await fetchImpl("/api/v1/device-auth/logout", {
    method: "POST",
    credentials: "include",
  });
  if (!res.ok && res.status !== 401) {
    throw new Error(await readApiError(res, `Device sign-out failed (HTTP ${res.status})`));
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

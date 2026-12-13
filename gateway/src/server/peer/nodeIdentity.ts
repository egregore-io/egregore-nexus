import { execFileSync } from "node:child_process";
import {
  createHash,
  createPrivateKey,
  createPublicKey,
  generateKeyPairSync,
  randomBytes,
  sign as cryptoSign,
  verify as cryptoVerify,
  type KeyObject,
} from "node:crypto";
import { chmodSync, existsSync, mkdirSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { homedir } from "node:os";
import { dirname, join } from "node:path";

/**
 * Fixed RFC 4122 namespace UUID used to hash OS machine IDs into Nexus node IDs.
 * Computed once as `UUIDv5(DNS_NAMESPACE, "nexus.egregorelabs.io")`.
 */
export const NEXUS_NODE_ID_NAMESPACE = "74b636d3-9bbe-587f-8484-5d5ff381b070";

const NEXUS_NODE_ID_NAMESPACE_BYTES = Buffer.from(
  NEXUS_NODE_ID_NAMESPACE.replace(/-/g, ""),
  "hex",
);

/** Ordered Linux OS machine-identity sources checked when deriving the local node ID. */
export const LINUX_MACHINE_ID_PATHS: readonly string[] = [
  "/etc/machine-id",
  "/var/lib/dbus/machine-id",
  "/sys/class/dmi/id/product_uuid",
  "/sys/devices/virtual/dmi/id/product_uuid",
];

const REJECTED_PLACEHOLDERS = new Set([
  "uninitialized",
  "default",
  "unknown",
  "none",
  "localhost",
  "to be filled by o.e.m.",
  "not specified",
  "not set",
]);

export class NodeIdentityUnavailableError extends Error {
  readonly code = "node_identity_unavailable" as const;

  constructor(message: string) {
    super(message);
    this.name = "NodeIdentityUnavailableError";
  }
}

/** Resolve `<NEXUS_HOME>` identically to Gateway store configuration. */
export function resolveNexusHome(
  env: NodeJS.ProcessEnv = process.env,
  home: string = homedir(),
): string {
  const raw = env.NEXUS_HOME?.trim();
  if (!raw) return join(home, ".nexus");
  if (raw === "~") return home;
  if (raw.startsWith("~/")) return join(home, raw.slice(2));
  return raw;
}

/**
 * Canonicalize a raw OS machine ID and reject empty, short, or known cloned/placeholder values.
 */
export function canonicalizeMachineId(raw: string): string | undefined {
  const withoutTrailingNul = raw.replace(/\0+$/, "");
  if (withoutTrailingNul.includes("\0")) {
    return undefined;
  }
  const trimmed = withoutTrailingNul.trim().toLowerCase();
  if (trimmed.length < 8) {
    return undefined;
  }
  if (REJECTED_PLACEHOLDERS.has(trimmed)) {
    return undefined;
  }
  const collapsed = trimmed.replace(/-/g, "");
  if (!collapsed || /^0+$/.test(collapsed) || /^f+$/.test(collapsed)) {
    return undefined;
  }
  return trimmed;
}

/** Deterministically derive a canonical lowercase RFC 4122 UUIDv5 from a raw OS machine ID. */
export function deriveNodeIdFromMachineId(rawMachineId: string): string {
  const canonical = canonicalizeMachineId(rawMachineId);
  if (!canonical) {
    throw new NodeIdentityUnavailableError(
      "OS machine ID is empty, too short, or a known placeholder/cloned value",
    );
  }

  const hash = createHash("sha1")
    .update(NEXUS_NODE_ID_NAMESPACE_BYTES)
    .update(Buffer.from(canonical, "utf8"))
    .digest();

  const bytes = Buffer.from(hash.subarray(0, 16));
  bytes[6] = (bytes[6]! & 0x0f) | 0x50;
  bytes[8] = (bytes[8]! & 0x3f) | 0x80;

  const hex = bytes.toString("hex");
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20, 32)}`;
}

export interface DeriveLocalNodeIdOptions {
  /** @internal Test hook for injecting a deterministic OS machine ID reader. */
  readMachineId?: () => string;
  /** @internal Test hook for overriding `process.platform`. */
  platform?: NodeJS.Platform;
  /** @internal Test hook for overriding Linux machine-ID candidate paths. */
  linuxPaths?: readonly string[];
  /** @internal Test hook for overriding file reads. */
  readFile?: (path: string) => string;
  /** @internal Test hook for overriding command execution (`ioreg` / `reg`). */
  execCommand?: (file: string, args: readonly string[]) => string;
}

/**
 * Derive the local node UUID deterministically from the host OS machine identity.
 *
 * Never reads or writes a persisted random UUID (`node.json`) and never invents a fallback
 * UUID: fails closed with [`NodeIdentityUnavailableError`] naming the checked OS source(s).
 */
export function deriveLocalNodeId(options: DeriveLocalNodeIdOptions = {}): string {
  if (options.readMachineId) {
    let raw: string;
    try {
      raw = options.readMachineId();
    } catch (error) {
      if (error instanceof NodeIdentityUnavailableError) throw error;
      throw new NodeIdentityUnavailableError(
        `cannot derive node ID: failed to read machine identity (${error instanceof Error ? error.message : String(error)})`,
      );
    }
    return deriveNodeIdFromMachineId(raw);
  }

  const platform = options.platform ?? process.platform;
  const execFn =
    options.execCommand ??
    ((file, args) =>
      execFileSync(file, [...args], {
        encoding: "utf8",
        timeout: 5_000,
        stdio: ["ignore", "pipe", "pipe"],
      }));

  if (platform === "linux") {
    return deriveNodeIdFromLinuxFiles(
      options.linuxPaths ?? LINUX_MACHINE_ID_PATHS,
      options.readFile,
    );
  }

  if (platform === "darwin") {
    let stdout: string;
    try {
      stdout = execFn("ioreg", ["-rd1", "-c", "IOPlatformExpertDevice"]);
    } catch (error) {
      throw new NodeIdentityUnavailableError(
        `cannot derive node ID on macOS: failed to read IOPlatformUUID via \`ioreg -rd1 -c IOPlatformExpertDevice\` (${error instanceof Error ? error.message : String(error)})`,
      );
    }
    const raw = parseMacOsIoPlatformUuid(stdout);
    if (!raw) {
      throw new NodeIdentityUnavailableError(
        "cannot derive node ID on macOS: IOPlatformUUID was not present in `ioreg -rd1 -c IOPlatformExpertDevice` output",
      );
    }
    try {
      return deriveNodeIdFromMachineId(raw);
    } catch (error) {
      throw new NodeIdentityUnavailableError(
        `cannot derive node ID on macOS: IOPlatformUUID from \`ioreg -rd1 -c IOPlatformExpertDevice\` is invalid (${error instanceof Error ? error.message : String(error)})`,
      );
    }
  }

  if (platform === "win32") {
    let stdout: string;
    try {
      stdout = execFn("reg", [
        "query",
        "HKLM\\SOFTWARE\\Microsoft\\Cryptography",
        "/v",
        "MachineGuid",
        "/reg:64",
      ]);
    } catch {
      try {
        stdout = execFn("reg", [
          "query",
          "HKLM\\SOFTWARE\\Microsoft\\Cryptography",
          "/v",
          "MachineGuid",
        ]);
      } catch (error) {
        throw new NodeIdentityUnavailableError(
          `cannot derive node ID on Windows: failed to query MachineGuid in HKLM\\SOFTWARE\\Microsoft\\Cryptography (${error instanceof Error ? error.message : String(error)})`,
        );
      }
    }
    const raw = parseWindowsMachineGuid(stdout);
    if (!raw) {
      throw new NodeIdentityUnavailableError(
        "cannot derive node ID on Windows: MachineGuid was not found in HKLM\\SOFTWARE\\Microsoft\\Cryptography `reg query` output",
      );
    }
    try {
      return deriveNodeIdFromMachineId(raw);
    } catch (error) {
      throw new NodeIdentityUnavailableError(
        `cannot derive node ID on Windows: MachineGuid in HKLM\\SOFTWARE\\Microsoft\\Cryptography is invalid (${error instanceof Error ? error.message : String(error)})`,
      );
    }
  }

  throw new NodeIdentityUnavailableError(
    `cannot derive node ID: unsupported OS platform "${platform}" (expected Linux /etc/machine-id or DMI product_uuid, macOS IOPlatformUUID, or Windows MachineGuid)`,
  );
}

/** Ordered Linux fallback across machine-id and DMI `product_uuid` files. */
export function deriveNodeIdFromLinuxFiles(
  paths: readonly string[] = LINUX_MACHINE_ID_PATHS,
  readFile: (path: string) => string = (filePath) => readFileSync(filePath, "utf8"),
): string {
  const diagnostics: string[] = [];
  for (const path of paths) {
    let raw: string;
    try {
      raw = readFile(path);
    } catch (error) {
      diagnostics.push(`${path}: ${error instanceof Error ? error.message : String(error)}`);
      continue;
    }
    try {
      return deriveNodeIdFromMachineId(raw);
    } catch {
      diagnostics.push(`${path}: invalid or placeholder machine ID`);
    }
  }
  throw new NodeIdentityUnavailableError(
    `cannot derive node ID on Linux: no valid machine identity found (checked ${diagnostics.join("; ")})`,
  );
}

/** Parse `"IOPlatformUUID" = "..."` from `ioreg -rd1 -c IOPlatformExpertDevice` output. */
export function parseMacOsIoPlatformUuid(output: string): string | undefined {
  const match = /"IOPlatformUUID"\s*=\s*"([^"]+)"/.exec(output);
  return match?.[1];
}

/** Parse `MachineGuid    REG_SZ    <guid>` from Windows `reg query` output. */
export function parseWindowsMachineGuid(output: string): string | undefined {
  for (const line of output.split(/\r?\n/)) {
    const match = /^\s*MachineGuid\s+REG_\w+\s+(.+?)\s*$/i.exec(line);
    if (match?.[1]) {
      return match[1];
    }
  }
  return undefined;
}

export const NODE_SIGNING_KEY_FILENAME = "node-signing-key.json";

export class NodeSigningIdentityError extends Error {
  readonly code: "node_signing_identity_error" | "node_signing_identity_mismatch";

  constructor(
    message: string,
    code: "node_signing_identity_error" | "node_signing_identity_mismatch" = "node_signing_identity_error",
  ) {
    super(message);
    this.name = "NodeSigningIdentityError";
    this.code = code;
  }
}

export interface NodeSigningIdentity {
  readonly nodeId: string;
  readonly keyEpoch: number;
  readonly publicKeySpkiB64: string;
  readonly fingerprint: string;
  signNodeStatement(bytes: Uint8Array | string): string;
  verifyNodeStatement(bytes: Uint8Array | string, signatureB64: string): boolean;
}

export interface NodeSigningIdentityOptions extends DeriveLocalNodeIdOptions {
  nexusHome?: string;
  keyPath?: string;
  env?: NodeJS.ProcessEnv;
  now?: () => number;
}

interface PersistedNodeSigningKeyRecord {
  version: 1;
  nodeId: string;
  keyEpoch: number;
  algorithm: "ed25519";
  publicKeySpkiB64: string;
  privateKeyPkcs8B64: string;
  createdAt: number;
  rotatedAt: number | null;
}

/** Compute canonical SHA-256 hex fingerprint over DER-encoded SPKI public key bytes. */
export function computeSpkiFingerprint(publicKeySpkiB64: string): string {
  const der = decodeB64(publicKeySpkiB64);
  if (der.length === 0) {
    throw new NodeSigningIdentityError("invalid empty SPKI public key");
  }
  const key = createPublicKey({ key: der, format: "der", type: "spki" });
  const canonicalDer = key.export({ format: "der", type: "spki" }) as Buffer;
  return createHash("sha256").update(canonicalDer).digest("hex");
}

/** Verify an Ed25519 node statement signature against a SPKI base64/base64url public key. */
export function verifyNodeStatement(
  bytes: Uint8Array | string,
  signatureB64: string,
  publicKeySpkiB64: string,
): boolean {
  try {
    const payload = typeof bytes === "string" ? Buffer.from(bytes, "utf8") : Buffer.from(bytes);
    const sig = decodeB64(signatureB64);
    const der = decodeB64(publicKeySpkiB64);
    if (sig.length === 0 || der.length === 0) return false;
    const publicKey = createPublicKey({ key: der, format: "der", type: "spki" });
    if (publicKey.asymmetricKeyType !== "ed25519") return false;
    return cryptoVerify(null, payload, publicKey, sig);
  } catch {
    return false;
  }
}

export function resolveNodeSigningKeyPath(
  options: Pick<NodeSigningIdentityOptions, "nexusHome" | "keyPath" | "env"> = {},
): string {
  if (options.keyPath) return options.keyPath;
  const home = options.nexusHome?.trim() || resolveNexusHome(options.env);
  return join(home, NODE_SIGNING_KEY_FILENAME);
}

/**
 * Load or initialize the durable Ed25519 node signing identity bound to `deriveLocalNodeId()`.
 * Persists the private key with strict `0600` permissions and never exposes it on the returned handle.
 */
export function loadOrCreateNodeSigningIdentity(
  options: NodeSigningIdentityOptions = {},
): NodeSigningIdentity {
  const nodeId = deriveLocalNodeId(options);
  const keyPath = resolveNodeSigningKeyPath(options);
  if (existsSync(keyPath)) {
    const record = readPersistedSigningKey(keyPath, nodeId);
    return buildSigningIdentityHandle(record);
  }
  const created = generateSigningKeyRecord(nodeId, 1, (options.now ?? Date.now)(), null);
  writePersistedSigningKey(keyPath, created);
  return buildSigningIdentityHandle(created);
}

/**
 * Rotate the durable Ed25519 node signing identity to `keyEpoch + 1` (or epoch `1` if absent).
 * Fails closed if an existing key file is bound to a different `nodeId`.
 */
export function rotateNodeSigningIdentity(
  options: NodeSigningIdentityOptions = {},
): NodeSigningIdentity {
  const nodeId = deriveLocalNodeId(options);
  const keyPath = resolveNodeSigningKeyPath(options);
  let nextEpoch = 1;
  if (existsSync(keyPath)) {
    const existing = readPersistedSigningKey(keyPath, nodeId);
    nextEpoch = existing.keyEpoch + 1;
  }
  const now = (options.now ?? Date.now)();
  const rotated = generateSigningKeyRecord(nodeId, nextEpoch, now, now);
  writePersistedSigningKey(keyPath, rotated);
  return buildSigningIdentityHandle(rotated);
}

function generateSigningKeyRecord(
  nodeId: string,
  keyEpoch: number,
  createdAt: number,
  rotatedAt: number | null,
): PersistedNodeSigningKeyRecord {
  const { publicKey, privateKey } = generateKeyPairSync("ed25519");
  const publicDer = publicKey.export({ format: "der", type: "spki" }) as Buffer;
  const privateDer = privateKey.export({ format: "der", type: "pkcs8" }) as Buffer;
  return {
    version: 1,
    nodeId,
    keyEpoch,
    algorithm: "ed25519",
    publicKeySpkiB64: publicDer.toString("base64"),
    privateKeyPkcs8B64: privateDer.toString("base64"),
    createdAt,
    rotatedAt,
  };
}

function readPersistedSigningKey(
  keyPath: string,
  expectedNodeId: string,
): PersistedNodeSigningKeyRecord {
  let raw: string;
  try {
    raw = readFileSync(keyPath, "utf8");
  } catch (error) {
    throw new NodeSigningIdentityError(
      `failed to read node signing key: ${error instanceof Error ? error.message : String(error)}`,
    );
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    throw new NodeSigningIdentityError("corrupt node signing key JSON");
  }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new NodeSigningIdentityError("invalid node signing key record");
  }
  const rec = parsed as Partial<PersistedNodeSigningKeyRecord>;
  if (rec.version !== 1 || rec.algorithm !== "ed25519") {
    throw new NodeSigningIdentityError("unsupported node signing key format");
  }
  if (typeof rec.nodeId !== "string" || rec.nodeId !== expectedNodeId) {
    throw new NodeSigningIdentityError(
      `node signing key nodeId mismatch (expected ${expectedNodeId}, found ${String(rec.nodeId ?? "")})`,
      "node_signing_identity_mismatch",
    );
  }
  if (!Number.isSafeInteger(rec.keyEpoch) || (rec.keyEpoch as number) < 1) {
    throw new NodeSigningIdentityError("invalid node signing keyEpoch");
  }
  if (typeof rec.publicKeySpkiB64 !== "string" || typeof rec.privateKeyPkcs8B64 !== "string") {
    throw new NodeSigningIdentityError("missing node signing key material");
  }
  const privKey = createPrivateKey({
    key: decodeB64(rec.privateKeyPkcs8B64),
    format: "der",
    type: "pkcs8",
  });
  if (privKey.asymmetricKeyType !== "ed25519") {
    throw new NodeSigningIdentityError("node signing private key is not Ed25519");
  }
  const derivedPubDer = createPublicKey(privKey).export({ format: "der", type: "spki" }) as Buffer;
  const storedPubDer = createPublicKey({
    key: decodeB64(rec.publicKeySpkiB64),
    format: "der",
    type: "spki",
  }).export({ format: "der", type: "spki" }) as Buffer;
  if (!derivedPubDer.equals(storedPubDer)) {
    throw new NodeSigningIdentityError("node signing public/private key mismatch");
  }
  return {
    version: 1,
    nodeId: rec.nodeId,
    keyEpoch: rec.keyEpoch as number,
    algorithm: "ed25519",
    publicKeySpkiB64: storedPubDer.toString("base64"),
    privateKeyPkcs8B64: rec.privateKeyPkcs8B64,
    createdAt: typeof rec.createdAt === "number" ? rec.createdAt : 0,
    rotatedAt: typeof rec.rotatedAt === "number" ? rec.rotatedAt : null,
  };
}

function writePersistedSigningKey(
  keyPath: string,
  record: PersistedNodeSigningKeyRecord,
): void {
  const dir = dirname(keyPath);
  mkdirSync(dir, { recursive: true, mode: 0o700 });
  const tempPath = `${keyPath}.tmp-${process.pid}-${randomBytes(6).toString("hex")}`;
  const serialized = `${JSON.stringify(record, null, 2)}\n`;
  writeFileSync(tempPath, serialized, { encoding: "utf8", mode: 0o600 });
  try {
    chmodSync(tempPath, 0o600);
  } catch {
    // Best-effort on non-POSIX filesystems.
  }
  renameSync(tempPath, keyPath);
  try {
    chmodSync(keyPath, 0o600);
  } catch {
    // Best-effort on non-POSIX filesystems.
  }
}

function buildSigningIdentityHandle(record: PersistedNodeSigningKeyRecord): NodeSigningIdentity {
  const privateKey: KeyObject = createPrivateKey({
    key: decodeB64(record.privateKeyPkcs8B64),
    format: "der",
    type: "pkcs8",
  });
  const publicKeySpkiB64 = record.publicKeySpkiB64;
  const fingerprint = computeSpkiFingerprint(publicKeySpkiB64);
  const { nodeId, keyEpoch } = record;
  return Object.freeze({
    nodeId,
    keyEpoch,
    publicKeySpkiB64,
    fingerprint,
    signNodeStatement(bytes: Uint8Array | string): string {
      const payload = typeof bytes === "string" ? Buffer.from(bytes, "utf8") : Buffer.from(bytes);
      return cryptoSign(null, payload, privateKey).toString("base64url");
    },
    verifyNodeStatement(bytes: Uint8Array | string, signatureB64: string): boolean {
      return verifyNodeStatement(bytes, signatureB64, publicKeySpkiB64);
    },
  });
}

function decodeB64(value: string): Buffer {
  const cleaned = value.trim();
  if (!cleaned) return Buffer.alloc(0);
  if (cleaned.includes("-") || cleaned.includes("_")) {
    return Buffer.from(cleaned, "base64url");
  }
  return Buffer.from(cleaned, "base64");
}

import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";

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

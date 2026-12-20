/**
 * Neutral, capability-driven lookup over `$NEXUS_HOME/plugins/registry.json`.
 *
 * Keeps Gateway modules decoupled from hardcoded plugin IDs, binary filenames,
 * CLI subcommands, and plugin-owned storage/discovery filenames.
 */
import fs from "node:fs";
import path from "node:path";

export interface StoredPluginOwnedFileSpec {
  file: string;
  format?: string;
  mode?: string;
  purpose?: string;
  retention?: string;
}

export interface StoredPluginStorageManifest {
  prefix?: string;
  ownedFiles?: Array<StoredPluginOwnedFileSpec | string>;
}

export interface StoredPluginManifest {
  schemaVersion: number;
  id: string;
  package: string;
  version: string;
  binary: string;
  cliSubcommand?: string | null;
  stateDir?: string | null;
  capabilities?: string[];
  files?: Record<string, string>;
  storage?: StoredPluginStorageManifest;
  providerProtocol?: {
    accountsV1?: {
      command?: string[];
    };
  };
}

export interface StoredPluginRecord {
  id: string;
  state: "installed" | "enabled" | "disabled";
  stateDir?: string | null;
  installDir: string;
  activatedBinary?: string;
  manifest: StoredPluginManifest;
}

export interface StoredPluginRegistry {
  schemaVersion: number;
  plugins?: Record<string, StoredPluginRecord>;
}

const SAFE_STATE_DIR_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/;

export function readPluginRegistry(nexusHome: string): StoredPluginRegistry | null {
  const regPath = path.join(nexusHome, "plugins", "registry.json");
  try {
    const stat = fs.lstatSync(regPath);
    if (stat.isSymbolicLink() || !stat.isFile()) return null;
    const raw = fs.readFileSync(regPath, "utf8");
    const parsed = JSON.parse(raw) as StoredPluginRegistry;
    if (!parsed || typeof parsed !== "object" || parsed.schemaVersion !== 1) return null;
    return parsed;
  } catch (err) {
    if ((err as NodeJS.ErrnoException)?.code !== "ENOENT") {
      const msg = err instanceof Error ? err.message : String(err);
      process.stderr.write(`[gateway:registry] failed to read plugin registry at ${regPath}: ${msg}\n`);
    }
    return null;
  }
}

export function findEnabledPluginByCapability(
  nexusHome: string,
  capability: string,
): StoredPluginRecord | null {
  const reg = readPluginRegistry(nexusHome);
  if (!reg?.plugins) return null;
  for (const record of Object.values(reg.plugins)) {
    if (
      record &&
      record.state === "enabled" &&
      Array.isArray(record.manifest?.capabilities) &&
      record.manifest.capabilities.includes(capability)
    ) {
      return record;
    }
  }
  return null;
}

/**
 * Extract relative owned filenames from manifest v2 `storage.ownedFiles`
 * (`Array<{ file, format, mode, purpose, retention? }>`).
 */
export function listPluginOwnedFileNames(record: StoredPluginRecord): string[] {
  const raw = record.manifest?.storage?.ownedFiles;
  if (!Array.isArray(raw)) return [];
  const names: string[] = [];
  for (const entry of raw) {
    if (entry && typeof entry === "object" && typeof entry.file === "string") {
      const file = entry.file.trim();
      if (file) names.push(file);
    }
  }
  return names;
}

/**
 * Resolve a plugin's state directory under `$NEXUS_HOME` from its registered
 * `stateDir` (or `manifest.stateDir`), failing closed (`null`) whenever `stateDir`
 * is absent/null, unsafe, or a symlink.
 */
export function resolvePluginStateDir(
  nexusHome: string,
  record: StoredPluginRecord,
): string | null {
  const rawStateDir =
    record.stateDir !== undefined ? record.stateDir : record.manifest?.stateDir;
  if (typeof rawStateDir !== "string") return null;
  const candidate = rawStateDir.trim();
  if (!candidate || !SAFE_STATE_DIR_RE.test(candidate) || candidate === "." || candidate === "..") {
    return null;
  }
  const dir = path.join(nexusHome, candidate);
  try {
    const stat = fs.lstatSync(dir);
    if (stat.isSymbolicLink() || !stat.isDirectory()) return null;
  } catch (err) {
    if ((err as NodeJS.ErrnoException)?.code !== "ENOENT") return null;
  }
  return dir;
}

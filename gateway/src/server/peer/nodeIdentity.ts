import { randomUUID } from "node:crypto";
import {
  chmodSync,
  closeSync,
  constants as fsConstants,
  fsyncSync,
  linkSync,
  mkdirSync,
  openSync,
  readFileSync,
  renameSync,
  unlinkSync,
  writeSync,
} from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";

import { PEER_NODE_UUID_REGEX } from "./protocol";

export const NODE_IDENTITY_FILE = "node.json";
export const NODE_IDENTITY_VERSION = 1;

interface NodeIdentityRecord {
  version?: unknown;
  nodeId?: unknown;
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

/** Canonical path to `<NEXUS_HOME>/node.json`. */
export function nodeIdentityPath(nexusHome: string): string {
  return join(nexusHome, NODE_IDENTITY_FILE);
}

export interface LoadOrCreateNodeIdOptions {
  /** @internal Test hook for simulating unsupported hardlink filesystems. */
  linkFile?: (tmpPath: string, filePath: string) => void;
}

const SLEEP_BUFFER = new Int32Array(new SharedArrayBuffer(4));

function sleepSyncMs(ms: number): void {
  Atomics.wait(SLEEP_BUFFER, 0, 0, ms);
}

/**
 * Load the persistent node UUID from `<NEXUS_HOME>/node.json`, or mint and atomically
 * create it on first run with `O_CREAT | O_EXCL` (`wx`, mode `0o600`).
 *
 * Corrupt files fail closed with a clear error (never silently regenerated). Concurrent
 * first-run startups never clobber a winning file: on `EEXIST`, the winner is re-read.
 */
export function loadOrCreateLocalNodeId(
  nexusHome: string = resolveNexusHome(),
  options: LoadOrCreateNodeIdOptions = {},
): string {
  const filePath = nodeIdentityPath(nexusHome);
  const existing = readExistingNodeId(filePath);
  if (existing !== undefined) {
    return existing;
  }

  mkdirSync(nexusHome, { recursive: true });
  const minted = randomUUID().toLowerCase();
  const payload = `${JSON.stringify({ version: NODE_IDENTITY_VERSION, nodeId: minted }, null, 2)}\n`;
  const tmpPath = join(
    nexusHome,
    `.${NODE_IDENTITY_FILE}.${process.pid}.${randomUUID().slice(0, 8)}.tmp`,
  );
  const linkFn = options.linkFile ?? linkSync;

  try {
    writePrivateFileSynced(tmpPath, payload);
    chmodSync(tmpPath, 0o600);
    try {
      linkFn(tmpPath, filePath);
      syncParentDirBestEffort(nexusHome);
      return minted;
    } catch (error) {
      const code = errorCode(error);
      if (code === "EEXIST") {
        return readRequiredNodeId(filePath);
      }
      if (code === "EPERM" || code === "ENOTSUP" || code === "EXDEV") {
        const winner = publishViaLockAndRename(nexusHome, tmpPath, filePath);
        return winner ?? minted;
      }
      throw error;
    }
  } finally {
    try {
      unlinkSync(tmpPath);
    } catch {
      // Temp file may already be moved/unlinked or not created.
    }
  }
}

function publishViaLockAndRename(
  nexusHome: string,
  tmpPath: string,
  filePath: string,
): string | undefined {
  const lockPath = join(nexusHome, `.${NODE_IDENTITY_FILE}.init.lock`);
  const maxAttempts = 50;
  for (let attempt = 0; attempt < maxAttempts; attempt += 1) {
    let lockFd: number;
    try {
      lockFd = openSync(
        lockPath,
        fsConstants.O_WRONLY | fsConstants.O_CREAT | fsConstants.O_EXCL,
        0o600,
      );
    } catch (lockErr) {
      if (errorCode(lockErr) === "EEXIST") {
        const winner = readExistingNodeId(filePath);
        if (winner !== undefined) {
          return winner;
        }
        sleepSyncMs(10);
        continue;
      }
      throw lockErr;
    }
    closeSync(lockFd);
    try {
      const winner = readExistingNodeId(filePath);
      if (winner !== undefined) {
        return winner;
      }
      // Atomically swap the already-synced, mode-0600 temp file into place so
      // concurrent readers never observe an empty or partially written node.json.
      renameSync(tmpPath, filePath);
      syncParentDirBestEffort(nexusHome);
      return undefined;
    } finally {
      try {
        unlinkSync(lockPath);
      } catch {
        // Lock file already removed.
      }
    }
  }
  const finalWinner = readExistingNodeId(filePath);
  if (finalWinner !== undefined) {
    return finalWinner;
  }
  throw new Error(`timed out waiting for node identity initialization lock at ${lockPath}`);
}

function writePrivateFileSynced(filePath: string, payload: string): void {
  const bytes = Buffer.from(payload, "utf8");
  const fd = openSync(
    filePath,
    fsConstants.O_WRONLY | fsConstants.O_CREAT | fsConstants.O_EXCL,
    0o600,
  );
  try {
    let offset = 0;
    while (offset < bytes.length) {
      offset += writeSync(fd, bytes, offset, bytes.length - offset);
    }
    fsyncSync(fd);
  } finally {
    closeSync(fd);
  }
}

function syncParentDirBestEffort(dir: string): void {
  try {
    const fd = openSync(dir, fsConstants.O_RDONLY);
    try {
      fsyncSync(fd);
    } finally {
      closeSync(fd);
    }
  } catch {
    // Best-effort directory durability sync (some filesystems/platforms disallow directory fsync).
  }
}

function readExistingNodeId(filePath: string): string | undefined {
  let raw: string;
  try {
    raw = readFileSync(filePath, "utf8");
  } catch (error) {
    if (errorCode(error) === "ENOENT") {
      return undefined;
    }
    throw error;
  }
  return parseNodeIdentityFile(filePath, raw);
}

function readRequiredNodeId(filePath: string): string {
  const raw = readFileSync(filePath, "utf8");
  return parseNodeIdentityFile(filePath, raw);
}

function parseNodeIdentityFile(filePath: string, raw: string): string {
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw) as unknown;
  } catch (error) {
    throw new Error(
      `corrupt node identity file ${filePath}: ${error instanceof Error ? error.message : String(error)}`,
    );
  }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new Error(`corrupt node identity file ${filePath}: expected JSON object`);
  }
  const record = parsed as NodeIdentityRecord;
  if (record.version !== NODE_IDENTITY_VERSION) {
    throw new Error(
      `unsupported node identity version ${String(record.version)} in ${filePath} (expected ${NODE_IDENTITY_VERSION})`,
    );
  }
  if (typeof record.nodeId !== "string" || !PEER_NODE_UUID_REGEX.test(record.nodeId)) {
    throw new Error(
      `invalid nodeId ${JSON.stringify(record.nodeId)} in ${filePath} (expected canonical UUID)`,
    );
  }
  return record.nodeId.toLowerCase();
}

function errorCode(error: unknown): string | undefined {
  if (error && typeof error === "object" && "code" in error) {
    const code = (error as { code?: unknown }).code;
    return typeof code === "string" ? code : undefined;
  }
  return undefined;
}

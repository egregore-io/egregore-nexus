import { createHash } from "node:crypto";
import { constants } from "node:fs";
import { access, lstat, mkdir, open, readdir, readFile, realpath } from "node:fs/promises";
import { dirname, isAbsolute, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { writePrivateFileExclusive } from "../../../../packages/nexus/lib/private-file.mjs";
import { acquireKernelFence, type RecordingRootOwner } from "./ownership";

const RECORDING_CAPABILITY = "recording.pact";

export interface RecordingConfig { python: string; binary?: string; root: string; tokenFile?: string; gatewayUrl?: string }
export class RecordingError extends Error {
  constructor(readonly code: string, readonly status = 503) { super(code); }
}
const uid = () => process.getuid?.();

async function checkedPath(path: string, privateLeaf: boolean, directory: boolean) {
  if (!isAbsolute(path) || resolve(path) !== path) throw new RecordingError("recording_path_invalid");
  for (let current = path; ; current = dirname(current)) {
    const info = await lstat(current);
    if (info.isSymbolicLink()) throw new RecordingError("recording_symlink_refused");
    if (info.uid !== 0 && info.uid !== uid()) throw new RecordingError("recording_path_owner_invalid");
    if (current === path) {
      if ((directory ? !info.isDirectory() : !info.isFile()) ||
          (privateLeaf && (info.uid !== uid() || (info.mode & 0o077) !== 0)) ||
          (!privateLeaf && (info.mode & 0o022) !== 0)) throw new RecordingError("recording_permissions_invalid");
    } else if (!info.isDirectory() || ((info.mode & 0o022) !== 0 && !(info.mode & 0o1000))) {
      throw new RecordingError("recording_parent_unsafe");
    }
    if (dirname(current) === current) break;
  }
}

/** Explain why recording is disabled when `recordingConfig(env)` returns `null`. */
export function recordingDisabledReason(env: NodeJS.ProcessEnv = process.env): string {
  if (env.NEXUS_RECORDING_ENABLED?.trim() === "0") {
    return "explicitly_disabled";
  }
  return "recording_worker_not_found";
}

function bundledRecordingWorkerCandidates(env: NodeJS.ProcessEnv, nexusHome: string): string[] {
  const candidates: string[] = [];
  const pushUnique = (candidate: string) => {
    const resolved = resolve(candidate);
    if (!candidates.includes(resolved)) candidates.push(resolved);
  };
  const bundleRoot = env.NEXUS_RECORDING_BUNDLE_ROOT?.trim();
  if (bundleRoot && isAbsolute(bundleRoot)) {
    pushUnique(join(bundleRoot, "recording-worker", "bin", "python"));
  }
  pushUnique(join(nexusHome, "runtime", "recording-worker", "bin", "python"));
  // Installed release layout: <runtime>/gateway/scripts/nexus-gateway.mjs + <runtime>/recording-worker/bin/python
  const entryHints = [process.argv[1], fileURLToPath(import.meta.url)].filter(
    (p): p is string => typeof p === "string" && p.length > 0 && isAbsolute(p),
  );
  for (const hint of entryHints) {
    let cur = dirname(resolve(hint));
    for (let depth = 0; depth < 5; depth++) {
      pushUnique(join(cur, "recording-worker", "bin", "python"));
      const next = dirname(cur);
      if (next === cur) break;
      cur = next;
    }
  }
  return candidates;
}

async function discoverPluginRecorderBinary(nexusHome: string): Promise<string | null> {
  const pluginsDir = join(nexusHome, "plugins");
  const registryPath = join(pluginsDir, "registry.json");
  try {
    await lstat(registryPath);
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") return null;
    throw error;
  }
  await checkedPath(registryPath, true, false);
  let parsed: unknown;
  try {
    parsed = JSON.parse(await readFile(registryPath, "utf8"));
  } catch {
    return null;
  }
  const plugins = (parsed as { plugins?: Record<string, unknown> })?.plugins;
  if (!plugins || typeof plugins !== "object") return null;

  let canonPluginsDir: string | null = null;
  for (const record of Object.values(plugins)) {
    const rec = record as {
      state?: string;
      installDir?: string;
      manifest?: {
        binary?: string;
        capabilities?: unknown;
        files?: Record<string, string>;
      };
    };
    if (rec?.state !== "enabled") continue;
    const caps = rec.manifest?.capabilities;
    if (!Array.isArray(caps) || !caps.includes(RECORDING_CAPABILITY)) continue;

    // An enabled recording.pact plugin is declared: fail closed on any integrity/confinement error.
    if (typeof rec.installDir !== "string" || !isAbsolute(rec.installDir)) {
      throw new RecordingError("recording_plugin_verification_failed");
    }
    const relBin = rec.manifest?.binary;
    if (typeof relBin !== "string" || !relBin.trim() || relBin.startsWith("/") || relBin.split(/[/\\]/).includes("..")) {
      throw new RecordingError("recording_plugin_verification_failed");
    }
    const expectedSha = rec.manifest?.files?.[relBin];
    if (typeof expectedSha !== "string" || !/^[0-9a-f]{64}$/.test(expectedSha)) {
      throw new RecordingError("recording_plugin_verification_failed");
    }
    try {
      canonPluginsDir ??= await realpath(pluginsDir);
      const installDir = resolve(rec.installDir);
      const canonInstall = await realpath(installDir);
      if (!canonInstall.startsWith(`${canonPluginsDir}/`)) {
        throw new RecordingError("recording_plugin_verification_failed");
      }
      const candidate = resolve(installDir, relBin);
      if (!candidate.startsWith(`${installDir}/`)) {
        throw new RecordingError("recording_plugin_verification_failed");
      }
      const binInfo = await lstat(candidate);
      if (!binInfo.isFile() || binInfo.isSymbolicLink()) {
        throw new RecordingError("recording_plugin_verification_failed");
      }
      const canonBin = await realpath(candidate);
      if (!canonBin.startsWith(`${canonInstall}/`)) {
        throw new RecordingError("recording_plugin_verification_failed");
      }
      await checkedPath(canonBin, false, false);
      await access(canonBin, constants.X_OK);
      const actualSha = createHash("sha256").update(await readFile(canonBin)).digest("hex");
      if (actualSha !== expectedSha) {
        throw new RecordingError("recording_plugin_verification_failed");
      }
      return canonBin;
    } catch (error) {
      if (error instanceof RecordingError) throw error;
      throw new RecordingError("recording_plugin_verification_failed");
    }
  }
  return null;
}

async function discoverBundledRecordingConfig(
  env: NodeJS.ProcessEnv,
): Promise<{ python: string; binary?: string; root: string } | null> {
  if (env.NEXUS_RECORDING_ENABLED?.trim() === "0") return null;
  const rawNexusHome = env.NEXUS_HOME?.trim();
  const rawHome = env.HOME?.trim();
  const nexusHome = rawNexusHome && isAbsolute(rawNexusHome)
    ? resolve(rawNexusHome)
    : rawHome && isAbsolute(rawHome)
      ? join(resolve(rawHome), ".nexus")
      : null;
  if (!nexusHome) return null;
  const pluginBin = await discoverPluginRecorderBinary(nexusHome);
  if (pluginBin) {
    return { python: "", binary: pluginBin, root: join(nexusHome, "recordings") };
  }
  for (const candidate of bundledRecordingWorkerCandidates(env, nexusHome)) {
    try {
      await access(candidate, constants.X_OK);
      return { python: candidate, root: join(nexusHome, "recordings") };
    } catch {
      // Candidate absent or not executable; keep probing remaining layout paths.
    }
  }
  return null;
}

export async function recordingConfig(env: NodeJS.ProcessEnv = process.env): Promise<RecordingConfig | null> {
  let python = env.NEXUS_RECORDING_PYTHON?.trim();
  let binary = env.NEXUS_RECORDING_BINARY?.trim();
  let root = env.NEXUS_RECORDING_ROOT?.trim();
  const tokenFile = env.NEXUS_RECORDING_TOKEN_FILE?.trim();
  const gatewayUrl = env.NEXUS_RECORDING_GATEWAY_URL;
  if (!python && !binary && !root && !tokenFile && gatewayUrl === undefined) {
    const discovered = await discoverBundledRecordingConfig(env);
    if (!discovered) return null;
    python = discovered.python;
    binary = discovered.binary;
    root = discovered.root;
  }
  if ((!python && !binary) || !root) throw new RecordingError("recording_configuration_incomplete");
  // Preserve the exact SDK namespace (including an optional reverse-proxy base path).
  // Never derive durable identity from an untrusted request Host header.
  if (gatewayUrl !== undefined) {
    let url: URL;
    try { url = new URL(gatewayUrl); }
    catch { throw new RecordingError("recording_gateway_url_invalid"); }
    const authority = gatewayUrl.match(/^https?:\/\/([^/]+)/i)?.[1];
    if (!authority || authority.includes("@") || gatewayUrl.length > 4096 || /[\x00-\x20\x7f\\?#]/.test(gatewayUrl) || gatewayUrl.endsWith("/") ||
        !["http:", "https:"].includes(url.protocol) || !url.hostname || url.username || url.password) {
      throw new RecordingError("recording_gateway_url_invalid");
    }
  }
  if (binary) {
    if (!isAbsolute(binary) || resolve(binary) !== binary) throw new RecordingError("recording_path_invalid");
    await checkedPath(binary, false, false);
    const binInfo = await lstat(binary);
    if (binInfo.uid !== 0 && binInfo.uid !== uid()) throw new RecordingError("recording_interpreter_owner_invalid");
    await access(binary, constants.X_OK);
  } else {
    if (!python || !isAbsolute(python) || resolve(python) !== python) throw new RecordingError("recording_path_invalid");
    const executable = await realpath(python);
    await checkedPath(executable, false, false);
    const executableInfo = await lstat(executable);
    if (executableInfo.uid !== 0 && executableInfo.uid !== uid()) throw new RecordingError("recording_interpreter_owner_invalid");
    if (python !== executable) {
      await checkedPath(dirname(python), false, true);
      await checkedPath(join(dirname(dirname(python)), "pyvenv.cfg"), false, false);
    }
    await access(python, constants.X_OK);
  }
  try { await lstat(root); }
  catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
    await checkedPath(dirname(root), false, true);
    await mkdir(root, { mode: 0o700 });
  }
  await checkedPath(root, true, true);
  if (tokenFile) await checkedPath(tokenFile, true, false);
  return {
    python: python ?? "",
    ...(binary ? { binary } : {}),
    root,
    ...(tokenFile ? { tokenFile } : {}),
    ...(gatewayUrl !== undefined ? { gatewayUrl } : {}),
  };
}

export async function readPrivateToken(path: string): Promise<string> {
  await checkedPath(path, true, false);
  const handle = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW);
  try {
    const info = await handle.stat();
    if (info.uid !== uid() || (info.mode & 0o077) !== 0 || !info.isFile() || info.size > 16385) throw new RecordingError("recording_token_invalid");
    const token = (await handle.readFile("utf8")).trim();
    if (!token || /[\r\n]/.test(token)) throw new RecordingError("recording_token_invalid");
    return token;
  } finally { await handle.close(); }
}

/** Process-lifetime kernel fence; stale legacy markers require explicit migration. */
export async function acquireRecordingRoot(root: string, gateway: string, python: string, signal?: AbortSignal, binary?: string): Promise<RecordingRootOwner> {
  await checkedPath(root, true, true);
  const lock = join(root, ".gateway-owner.lock");
  const manifest = join(root, ".gateway-recording.json");
  try { await lstat(lock); throw new RecordingError("recording_root_owned_or_abandoned"); }
  catch (error) { if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error; }
  for (const suffix of ["", "-journal", "-wal", "-shm"]) {
    try { await checkedPath(join(root, `.gateway-owner.fence${suffix}`), true, false); }
    catch (error) { if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error; }
  }
  const readManifest = async () => {
    try {
      await checkedPath(manifest, true, false);
      const data = JSON.parse(await readFile(manifest, "utf8"));
      if (data.version !== 1 || data.gateway !== gateway) throw new RecordingError("recording_root_identity_mismatch");
      return true;
    } catch (error) { if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error; return false; }
  };
  // Reject a permanent namespace mismatch before waiting on an active owner;
  // repeat under the fence so the preflight read grants no ownership authority.
  await readManifest();
  const release = await acquireKernelFence(root, python, signal, binary);
  try {
    const known = await readManifest();
    if (!known) {
      const fenceFiles = new Set(["", "-journal", "-wal", "-shm"].map(suffix => `.gateway-owner.fence${suffix}`));
      if ((await readdir(root)).some(name => !fenceFiles.has(name))) throw new RecordingError("recording_root_identity_missing");
      await writePrivateFileExclusive(manifest, JSON.stringify({ version: 1, gateway }));
    }
    release.assertHeld(); return release;
  } catch (error) { await release(); throw error; }
}

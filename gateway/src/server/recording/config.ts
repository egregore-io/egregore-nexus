import { parse as parseToml } from "smol-toml";
import { createHash } from "node:crypto";
import { constants } from "node:fs";
import { access, lstat, mkdir, open, readdir, readFile, realpath } from "node:fs/promises";
import { dirname, isAbsolute, join, relative, resolve, sep, win32 } from "node:path";
import { fileURLToPath } from "node:url";
import { writePrivateFileExclusive } from "../../../../packages/nexus/lib/private-file.mjs";
import { acquireKernelFence, type RecordingRootOwner } from "./ownership";
import {
  formatWin32VerdictDetail,
  logWin32Refusal,
  protectAndVerifyWin32Paths,
  verifyWin32PathSecurity,
  verifyWin32TargetsSecurity,
  windowsCanonicalForm,
  type Win32PathTarget,
  type Win32ProtectEntry,
  type Win32SecurityVerdict,
} from "./windowsPrivateFiles";

const RECORDING_CAPABILITY = "recording.pact";

export interface RecordingConfig { python: string; binary?: string; root: string; tokenFile?: string; gatewayUrl?: string }
export interface RecordingConfigOptions { ensureSubdirs?: readonly string[] }
export class RecordingError extends Error {
  constructor(readonly code: string, readonly status = 503, detail?: string) {
    super(detail ? `${code}: ${detail}` : code);
  }
}

interface VerifiedWin32Identity {
  dev: bigint;
  ino: bigint;
  isDir: boolean;
  privateLeaf: boolean;
}

const verifiedWin32PathsByConfig = new WeakMap<RecordingConfig, Map<string, VerifiedWin32Identity>>();

/** Copy verified Win32 file identities onto a derived RecordingConfig without adding own properties. */
export function deriveVerifiedRecordingConfig(
  base: RecordingConfig,
  overrides: Partial<RecordingConfig>,
): RecordingConfig {
  const derived: RecordingConfig = { ...base, ...overrides };
  const verified = verifiedWin32PathsByConfig.get(base);
  if (verified) {
    verifiedWin32PathsByConfig.set(derived, new Map(verified));
  }
  return derived;
}

/** Check whether `targetPath` was already verified for this config and still matches its live `(dev, ino)` identity. */
export async function isWin32PathVerifiedForConfig(
  config: RecordingConfig | undefined,
  targetPath: string,
  directory: boolean,
  privateLeaf: boolean,
): Promise<boolean> {
  if (!config) return false;
  const verified = verifiedWin32PathsByConfig.get(config);
  const entry = verified?.get(windowsCanonicalForm(targetPath));
  if (!entry || entry.isDir !== directory || (privateLeaf && !entry.privateLeaf)) return false;
  try {
    const info = await lstat(targetPath, { bigint: true });
    if (info.isSymbolicLink()) return false;
    if (directory ? !info.isDirectory() : !info.isFile()) return false;
    return info.dev === entry.dev && info.ino === entry.ino;
  } catch {
    return false;
  }
}

async function recordWin32VerifiedIdentities(
  config: RecordingConfig,
  targets: readonly Win32PathTarget[],
): Promise<void> {
  const map = verifiedWin32PathsByConfig.get(config) ?? new Map<string, VerifiedWin32Identity>();
  for (const target of targets) {
    try {
      const info = await lstat(target.path, { bigint: true });
      if (info.isSymbolicLink()) continue;
      if (target.isDir ? !info.isDirectory() : !info.isFile()) continue;
      const key = windowsCanonicalForm(target.path);
      const prev = map.get(key);
      map.set(key, {
        dev: info.dev,
        ino: info.ino,
        isDir: target.isDir,
        privateLeaf: target.privateLeaf || Boolean(prev?.privateLeaf),
      });
    } catch {
      // Skip if absent; caller will re-verify on next access.
    }
  }
  verifiedWin32PathsByConfig.set(config, map);
}

function throwForWin32Verdict(verdict: Win32SecurityVerdict): never {
  const code = verdict.reason === "reparse_point"
    ? "recording_symlink_refused"
    : verdict.reason === "bad_owner" || verdict.reason === "missing_owner"
      ? "recording_path_owner_invalid"
      : verdict.isAncestor
        ? "recording_parent_unsafe"
        : "recording_permissions_invalid";
  logWin32Refusal(code, verdict);
  throw new RecordingError(code, 503, formatWin32VerdictDetail(verdict));
}
const uid = () => process.getuid?.();
const enforcePosixPerms = () => process.platform !== "win32";

export function isContainedPath(child: string, parent: string, pathSep = sep): boolean {
  const impl = pathSep === "\\" ? win32 : { relative, isAbsolute };
  const rel = impl.relative(parent, child);
  return rel !== "" && rel !== ".." && !rel.startsWith(`..${pathSep}`) && !rel.startsWith("../") && !impl.isAbsolute(rel);
}

async function checkedPathLstatOnly(path: string, privateLeaf: boolean, directory: boolean): Promise<void> {
  if (!isAbsolute(path) || resolve(path) !== path) throw new RecordingError("recording_path_invalid");
  const posix = enforcePosixPerms();
  const currentUid = posix ? uid() : undefined;
  for (let current = path; ; current = dirname(current)) {
    const info = await lstat(current);
    if (info.isSymbolicLink()) throw new RecordingError("recording_symlink_refused");
    if (posix && info.uid !== 0 && info.uid !== currentUid) throw new RecordingError("recording_path_owner_invalid");
    if (current === path) {
      if ((directory ? !info.isDirectory() : !info.isFile()) ||
          (posix && privateLeaf && (info.uid !== currentUid || (info.mode & 0o077) !== 0)) ||
          (posix && !privateLeaf && (info.mode & 0o022) !== 0)) throw new RecordingError("recording_permissions_invalid");
    } else if (!info.isDirectory() || (posix && (info.mode & 0o022) !== 0 && !(info.mode & 0o1000))) {
      throw new RecordingError("recording_parent_unsafe");
    }
    if (dirname(current) === current) break;
  }
}

async function checkedPath(path: string, privateLeaf: boolean, directory: boolean) {
  await checkedPathLstatOnly(path, privateLeaf, directory);
  if (!enforcePosixPerms()) {
    const verdict = verifyWin32PathSecurity(path, { isDir: directory, privateLeaf });
    if (!verdict.ok) throwForWin32Verdict(verdict);
  }
}

async function checkedPathsBatch(items: readonly Win32PathTarget[]): Promise<void> {
  const deduped = new Map<string, Win32PathTarget>();
  for (const item of items) {
    const key = windowsCanonicalForm(item.path);
    const existing = deduped.get(key);
    if (!existing || (item.privateLeaf && !existing.privateLeaf)) {
      deduped.set(key, item);
    }
  }
  const uniqueTargets = [...deduped.values()];
  for (const item of uniqueTargets) {
    await checkedPathLstatOnly(item.path, item.privateLeaf, item.isDir);
  }
  if (!enforcePosixPerms() && uniqueTargets.length > 0) {
    const verdict = verifyWin32TargetsSecurity(uniqueTargets);
    if (!verdict.ok) throwForWin32Verdict(verdict);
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

async function discoverPluginRecorderBinary(
  nexusHome: string,
  deferWin32Targets?: Win32PathTarget[],
): Promise<string | null> {
  const pluginsDir = join(nexusHome, "plugins");
  const registryPath = join(pluginsDir, "registry.json");
  try {
    await lstat(registryPath);
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") return null;
    throw error;
  }
  if (deferWin32Targets && !enforcePosixPerms()) {
    await checkedPathLstatOnly(registryPath, true, false);
    deferWin32Targets.push({ path: registryPath, isDir: false, privateLeaf: true });
  } else {
    await checkedPath(registryPath, true, false);
  }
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
    if (
      typeof relBin !== "string" ||
      !relBin.trim() ||
      isAbsolute(relBin) ||
      relBin.startsWith("/") ||
      relBin.startsWith("\\") ||
      relBin.split(/[/\\]/).includes("..")
    ) {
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
      if (!isContainedPath(canonInstall, canonPluginsDir)) {
        throw new RecordingError("recording_plugin_verification_failed");
      }
      const candidate = resolve(installDir, relBin);
      if (!isContainedPath(candidate, installDir)) {
        throw new RecordingError("recording_plugin_verification_failed");
      }
      const binInfo = await lstat(candidate);
      if (!binInfo.isFile() || binInfo.isSymbolicLink()) {
        throw new RecordingError("recording_plugin_verification_failed");
      }
      const canonBin = await realpath(candidate);
      if (!isContainedPath(canonBin, canonInstall)) {
        throw new RecordingError("recording_plugin_verification_failed");
      }
      if (deferWin32Targets && !enforcePosixPerms()) {
        await checkedPathLstatOnly(canonBin, false, false);
        deferWin32Targets.push({ path: canonBin, isDir: false, privateLeaf: false });
      } else {
        await checkedPath(canonBin, false, false);
      }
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
  deferWin32Targets?: Win32PathTarget[],
): Promise<{ python: string; binary?: string; root: string } | null> {
  if (env.NEXUS_RECORDING_ENABLED?.trim() === "0") return null;
  const rawNexusHome = env.NEXUS_HOME?.trim();
  const rawHome = env.HOME?.trim() || env.USERPROFILE?.trim();
  const nexusHome = rawNexusHome && isAbsolute(rawNexusHome)
    ? resolve(rawNexusHome)
    : rawHome && isAbsolute(rawHome)
      ? join(resolve(rawHome), ".nexus")
      : null;
  if (!nexusHome) return null;
  const pluginBin = await discoverPluginRecorderBinary(nexusHome, deferWin32Targets);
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

async function recordingSettings(home: string): Promise<{ enabled?: boolean; root?: string }> {
  let text: string;
  try {
    text = await readFile(join(home, "nexus.toml"), "utf8");
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") return {};
    throw new RecordingError("recording_settings_unreadable");
  }
  try {
    const section = parseToml(text).recording;
    if (section === undefined) return {};
    if (!section || typeof section !== "object" || Array.isArray(section)) throw new Error();
    const enabled = "enabled" in section ? section.enabled : undefined;
    if (enabled !== undefined && typeof enabled !== "boolean") throw new Error();
    if (!("root" in section)) return { enabled };
    if (typeof section.root !== "string" || !isAbsolute(section.root) || resolve(section.root) !== section.root) {
      throw new Error();
    }
    return { enabled, root: section.root };
  } catch {
    throw new RecordingError("recording_settings_invalid");
  }
}

/** Reserve agent.output only for an enabled Gateway-owned recorder. When Nexus daemon owns
 * PACT recording (`NEXUS_DAEMON_PACT_RECORDER=1`), Gateway runs read-only with no HotCache
 * writer so direct tool observation may attach immediately. A historical archive alone does
 * not consume the hook. This probe never initializes a recording root. */
export async function recorderOwnsAgentHook(home: string, env: NodeJS.ProcessEnv = process.env): Promise<boolean> {
  if (env.NEXUS_DAEMON_PACT_RECORDER?.trim() === "1") return false;
  if (env.NEXUS_RECORDING_ENABLED?.trim() === "0" || (await recordingSettings(home)).enabled === false) return false;
  if (env.NEXUS_RECORDING_BINARY?.trim() || env.NEXUS_RECORDING_PYTHON?.trim()) return true;
  return Boolean(await discoverBundledRecordingConfig({ ...env, NEXUS_HOME: home }));
}

export async function recordingConfig(
  env: NodeJS.ProcessEnv = process.env,
  options: RecordingConfigOptions = {},
): Promise<RecordingConfig | null> {
  let python = env.NEXUS_RECORDING_PYTHON?.trim();
  let binary = env.NEXUS_RECORDING_BINARY?.trim();
  const userHome = env.HOME?.trim() || env.USERPROFILE?.trim();
  const home = env.NEXUS_HOME?.trim() || (userHome && join(userHome, ".nexus"));
  if (env.NEXUS_RECORDING_ENABLED?.trim() === "0") return null;
  const settings = home ? await recordingSettings(home) : {};
  if (settings.enabled === false) return null;
  const configured = settings.root;
  let root = configured;
  const tokenFile = env.NEXUS_RECORDING_TOKEN_FILE?.trim();
  const gatewayUrl = env.NEXUS_RECORDING_GATEWAY_URL;
  const preMkdirTargets: Win32PathTarget[] = [];
  if (!python && !binary) {
    const discovered = await discoverBundledRecordingConfig(env, preMkdirTargets);
    if (!discovered) {
      if (configured || tokenFile || gatewayUrl !== undefined) throw new RecordingError("recording_configuration_incomplete");
      if (!enforcePosixPerms() && preMkdirTargets.length > 0) {
        await checkedPathsBatch(preMkdirTargets);
      }
      return null;
    }
    python = discovered.python;
    binary = discovered.binary;
    root = configured ?? discovered.root;
  }
  if (home) root ??= join(home, "recordings");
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
  const posix = enforcePosixPerms();
  const currentUid = posix ? uid() : undefined;
  if (binary) {
    if (!isAbsolute(binary) || resolve(binary) !== binary) throw new RecordingError("recording_path_invalid");
    preMkdirTargets.push({ path: binary, isDir: false, privateLeaf: false });
    const binInfo = await lstat(binary);
    if (posix && binInfo.uid !== 0 && binInfo.uid !== currentUid) throw new RecordingError("recording_interpreter_owner_invalid");
    await access(binary, constants.X_OK);
  } else {
    if (!python || !isAbsolute(python) || resolve(python) !== python) throw new RecordingError("recording_path_invalid");
    const executable = await realpath(python);
    preMkdirTargets.push({ path: executable, isDir: false, privateLeaf: false });
    const executableInfo = await lstat(executable);
    if (posix && executableInfo.uid !== 0 && executableInfo.uid !== currentUid) throw new RecordingError("recording_interpreter_owner_invalid");
    if (python !== executable) {
      preMkdirTargets.push({ path: dirname(python), isDir: true, privateLeaf: false });
      preMkdirTargets.push({ path: join(dirname(dirname(python)), "pyvenv.cfg"), isDir: false, privateLeaf: false });
    }
    await access(python, constants.X_OK);
  }
  if (!isAbsolute(root) || resolve(root) !== root) throw new RecordingError("recording_path_invalid");
  const managedDirs = [root];
  for (const sub of options.ensureSubdirs ?? []) {
    if (!sub || sub.includes("/") || sub.includes("\\") || sub === "." || sub === "..") {
      throw new RecordingError("recording_path_invalid");
    }
    managedDirs.push(join(root, sub));
  }
  const missingDirs: string[] = [];
  for (const dir of managedDirs) {
    try {
      await lstat(dir);
      preMkdirTargets.push({ path: dir, isDir: true, privateLeaf: true });
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
      if (configured && dir === root) throw new RecordingError("recording_root_missing");
      if (missingDirs.length === 0) {
        preMkdirTargets.push({ path: dirname(dir), isDir: true, privateLeaf: false });
      }
      missingDirs.push(dir);
    }
  }
  if (tokenFile) {
    preMkdirTargets.push({ path: tokenFile, isDir: false, privateLeaf: true });
  }
  // Call 1: verify registry, binary/python, token, and existing roots/parent in one batch before creating directories.
  await checkedPathsBatch(preMkdirTargets);

  const createdTargets: Win32PathTarget[] = [];
  if (missingDirs.length > 0) {
    for (const dir of missingDirs) {
      await mkdir(dir, { mode: 0o700 });
      createdTargets.push({ path: dir, isDir: true, privateLeaf: true });
    }
    if (!posix) {
      // Call 2: protect + verify all newly created recording directories in a single PowerShell call.
      const protectEntries: Win32ProtectEntry[] = createdTargets.map((target) => ({
        path: target.path,
        isDir: true,
      }));
      const verdict = protectAndVerifyWin32Paths(protectEntries, createdTargets);
      if (!verdict.ok) throwForWin32Verdict(verdict);
    } else {
      for (const target of createdTargets) {
        await checkedPath(target.path, true, true);
      }
    }
  }
  const config: RecordingConfig = {
    python: python ?? "",
    ...(binary ? { binary } : {}),
    root,
    ...(tokenFile ? { tokenFile } : {}),
    ...(gatewayUrl !== undefined ? { gatewayUrl } : {}),
  };
  if (!posix) {
    await recordWin32VerifiedIdentities(config, [...preMkdirTargets, ...createdTargets]);
  }
  return config;
}

export async function readPrivateToken(path: string): Promise<string> {
  await checkedPath(path, true, false);
  const posix = enforcePosixPerms();
  const handle = await open(path, constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0));
  try {
    const info = await handle.stat();
    if ((posix && (info.uid !== uid() || (info.mode & 0o077) !== 0)) || !info.isFile() || info.size > 16385) throw new RecordingError("recording_token_invalid");
    const token = (await handle.readFile("utf8")).trim();
    if (!token || /[\r\n]/.test(token)) throw new RecordingError("recording_token_invalid");
    return token;
  } finally { await handle.close(); }
}

/** Process-lifetime kernel fence; stale legacy markers require explicit migration. */
export async function acquireRecordingRoot(
  root: string,
  gateway: string,
  python: string,
  signal?: AbortSignal,
  binary?: string,
  verifiedConfig?: RecordingConfig,
): Promise<RecordingRootOwner> {
  const posix = enforcePosixPerms();
  const lock = join(root, ".gateway-owner.lock");
  const manifest = join(root, ".gateway-recording.json");
  const preTargets: Win32PathTarget[] = [];
  if (posix || !(await isWin32PathVerifiedForConfig(verifiedConfig, root, true, true))) {
    preTargets.push({ path: root, isDir: true, privateLeaf: true });
  } else {
    await checkedPathLstatOnly(root, true, true);
  }
  try { await lstat(lock); throw new RecordingError("recording_root_owned_or_abandoned"); }
  catch (error) { if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error; }
  for (const suffix of ["", "-journal", "-wal", "-shm"]) {
    const candidate = join(root, `.gateway-owner.fence${suffix}`);
    try {
      await lstat(candidate);
      preTargets.push({ path: candidate, isDir: false, privateLeaf: true });
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
    }
  }
  let manifestBeforeFenceIdentity: { dev: bigint; ino: bigint } | null = null;
  try {
    const preManifestInfo = await lstat(manifest, { bigint: true });
    if (!preManifestInfo.isSymbolicLink() && preManifestInfo.isFile()) {
      manifestBeforeFenceIdentity = { dev: preManifestInfo.dev, ino: preManifestInfo.ino };
    }
    preTargets.push({ path: manifest, isDir: false, privateLeaf: true });
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
  }
  if (preTargets.length > 0) {
    await checkedPathsBatch(preTargets);
  }
  const readManifest = async (alreadyChecked: boolean) => {
    try {
      if (!alreadyChecked) {
        await checkedPath(manifest, true, false);
      }
      const data = JSON.parse(await readFile(manifest, "utf8"));
      if (data.version !== 1 || data.gateway !== gateway) throw new RecordingError("recording_root_identity_mismatch");
      return true;
    } catch (error) { if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error; return false; }
  };
  // Reject a permanent namespace mismatch before waiting on an active owner;
  // repeat under the fence so the preflight read grants no ownership authority.
  if (manifestBeforeFenceIdentity) {
    await readManifest(true);
  }
  const release = await acquireKernelFence(root, python, signal, binary);
  try {
    let manifestExistsUnderFence = false;
    let sameManifestIdentity = false;
    try {
      const underFenceInfo = await lstat(manifest, { bigint: true });
      manifestExistsUnderFence = true;
      sameManifestIdentity = Boolean(
        manifestBeforeFenceIdentity
        && !underFenceInfo.isSymbolicLink()
        && underFenceInfo.isFile()
        && underFenceInfo.dev === manifestBeforeFenceIdentity.dev
        && underFenceInfo.ino === manifestBeforeFenceIdentity.ino,
      );
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
    }
    const known = manifestExistsUnderFence ? await readManifest(sameManifestIdentity && !posix) : false;
    if (!known) {
      const fenceFiles = new Set(["", "-journal", "-wal", "-shm"].map(suffix => `.gateway-owner.fence${suffix}`));
      if ((await readdir(root)).some(name => !fenceFiles.has(name))) throw new RecordingError("recording_root_identity_missing");
      await writePrivateFileExclusive(manifest, JSON.stringify({ version: 1, gateway }));
      if (!posix) {
        const verdict = protectAndVerifyWin32Paths(
          [{ path: manifest, isDir: false }],
          [{ path: manifest, isDir: false, privateLeaf: true }],
        );
        if (!verdict.ok) throwForWin32Verdict(verdict);
      }
    }
    release.assertHeld(); return release;
  } catch (error) { await release(); throw error; }
}

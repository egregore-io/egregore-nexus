import { constants } from "node:fs";
import { access, lstat, mkdir, open, readdir, readFile, realpath } from "node:fs/promises";
import { dirname, isAbsolute, join, resolve } from "node:path";
import { acquireKernelFence, type RecordingRootOwner } from "./ownership";

export interface RecordingConfig { python: string; root: string; tokenFile?: string; gatewayUrl?: string }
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

export async function recordingConfig(env: NodeJS.ProcessEnv = process.env): Promise<RecordingConfig | null> {
  const python = env.NEXUS_RECORDING_PYTHON?.trim();
  const root = env.NEXUS_RECORDING_ROOT?.trim();
  const tokenFile = env.NEXUS_RECORDING_TOKEN_FILE?.trim();
  const gatewayUrl = env.NEXUS_RECORDING_GATEWAY_URL;
  if (!python && !root && !tokenFile && gatewayUrl === undefined) return null;
  if (!python || !root) throw new RecordingError("recording_configuration_incomplete");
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
  if (!isAbsolute(python) || resolve(python) !== python) throw new RecordingError("recording_path_invalid");
  const executable = await realpath(python);
  await checkedPath(executable, false, false);
  const executableInfo = await lstat(executable);
  if (executableInfo.uid !== 0 && executableInfo.uid !== uid()) throw new RecordingError("recording_interpreter_owner_invalid");
  if (python !== executable) {
    await checkedPath(dirname(python), false, true);
    await checkedPath(join(dirname(dirname(python)), "pyvenv.cfg"), false, false);
  }
  await access(python, constants.X_OK);
  try { await lstat(root); }
  catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
    await checkedPath(dirname(root), false, true);
    await mkdir(root, { mode: 0o700 });
  }
  await checkedPath(root, true, true);
  if (tokenFile) await checkedPath(tokenFile, true, false);
  return { python, root, ...(tokenFile ? { tokenFile } : {}), ...(gatewayUrl !== undefined ? { gatewayUrl } : {}) };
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
export async function acquireRecordingRoot(root: string, gateway: string, python: string, signal?: AbortSignal): Promise<RecordingRootOwner> {
  await checkedPath(root, true, true);
  const lock = join(root, ".gateway-owner.lock");
  const manifest = join(root, ".gateway-recording.json");
  try { await lstat(lock); throw new RecordingError("recording_root_owned_or_abandoned"); }
  catch (error) { if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error; }
  for (const suffix of ["", "-journal", "-wal", "-shm"]) {
    try { await checkedPath(join(root, `.gateway-owner.sqlite3${suffix}`), true, false); }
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
  const release = await acquireKernelFence(root, python, signal);
  try {
    const known = await readManifest();
    if (!known) {
      const fenceFiles = new Set(["", "-journal", "-wal", "-shm"].map(suffix => `.gateway-owner.sqlite3${suffix}`));
      if ((await readdir(root)).some(name => !fenceFiles.has(name))) throw new RecordingError("recording_root_identity_missing");
      const file = await open(manifest, "wx", 0o600);
      try { await file.writeFile(JSON.stringify({ version: 1, gateway })); await file.sync(); }
      finally { await file.close(); }
    }
    release.assertHeld(); return release;
  } catch (error) { await release(); throw error; }
}

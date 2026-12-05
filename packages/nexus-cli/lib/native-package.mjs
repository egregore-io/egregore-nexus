import {
  accessSync, closeSync, constants, copyFileSync, fstatSync, fsyncSync, linkSync,
  lstatSync, mkdirSync, openSync, readFileSync, readSync, realpathSync, renameSync, unlinkSync,
} from "node:fs";
import { createHash, randomUUID } from "node:crypto";
import { createRequire } from "node:module";
import { dirname, join, resolve } from "node:path";
import { platformTarget } from "./platform-target.mjs";

const MAX_METADATA_BYTES = 64 * 1024;
const MAX_NATIVE_BYTES = 512 * 1024 * 1024;

export class NativePackageError extends Error {
  constructor(code) {
    super(`Nexus native package unavailable (${code}); reinstall with optional dependencies enabled or set NEXUS_NATIVE_BIN.`);
    this.code = code;
  }
}
function fail(code) { throw new NativePackageError(code); }

function metadata(path) {
  try {
    const stat = lstatSync(path);
    if (!stat.isFile() || stat.size > MAX_METADATA_BYTES) return fail("invalid_metadata");
    const value = JSON.parse(readFileSync(path, "utf8"));
    if (!value || typeof value !== "object" || Array.isArray(value)) return fail("invalid_metadata");
    return value;
  } catch (error) {
    if (error instanceof NativePackageError) throw error;
    return fail("invalid_metadata");
  }
}
function one(value, expected) {
  return Array.isArray(value) && value.length === 1 && value[0] === expected;
}
function executable(path, platform) {
  try {
    if (!lstatSync(path).isFile()) return false;
    accessSync(path, platform === "win32" ? constants.F_OK : constants.X_OK);
    return true;
  } catch { return false; }
}
function digest(path) {
  let fd;
  try {
    fd = openSync(path, "r");
    const before = fstatSync(fd);
    if (!before.isFile() || before.size < 1 || before.size > MAX_NATIVE_BYTES) return fail("invalid_binary");
    const hash = createHash("sha256");
    const chunk = Buffer.allocUnsafe(64 * 1024);
    let bytes = 0;
    while (true) {
      const size = readSync(fd, chunk, 0, chunk.length, null);
      if (!size) break;
      bytes += size;
      if (bytes > MAX_NATIVE_BYTES) return fail("invalid_binary");
      hash.update(chunk.subarray(0, size));
    }
    const after = fstatSync(fd);
    if (bytes !== before.size || after.size !== before.size || after.mtimeMs !== before.mtimeMs) {
      return fail("invalid_binary");
    }
    return hash.digest("hex");
  } catch (error) {
    if (error instanceof NativePackageError) throw error;
    return fail("invalid_binary");
  } finally { if (fd !== undefined) closeSync(fd); }
}
function runtime() {
  return {
    platform: process.platform,
    arch: process.arch,
    glibcVersionRuntime: process.platform === "linux"
      ? process.report?.getReport?.().header?.glibcVersionRuntime : undefined,
  };
}

/** Resolve exactly one pinned platform dependency; npm owns fetching and package integrity. */
export function selectedNativePackage({ packageRoot, ...host } = {}) {
  const { platform, arch, glibcVersionRuntime } = { ...runtime(), ...host };
  const target = platformTarget({ platform, arch, glibcVersionRuntime });
  if (!target) return fail("unsupported_platform");
  const facade = metadata(join(packageRoot, "package.json"));
  const name = `@egregore/nexus-cli-${target}`;
  const version = facade.version;
  if (facade.name !== "@egregore/nexus-cli" || typeof version !== "string" || !version
    || facade.optionalDependencies?.[name] !== version) return fail("invalid_facade_version");
  let manifestPath;
  try {
    manifestPath = createRequire(join(resolve(packageRoot), "package.json")).resolve(`${name}/package.json`);
    lstatSync(manifestPath); // require.resolve may cache a path removed during package replacement.
  } catch { return fail("missing_platform_package"); }
  const root = dirname(manifestPath);
  const manifest = metadata(manifestPath);
  if (manifest.name !== name || manifest.version !== version) return fail("version_mismatch");
  if (!one(manifest.os, platform) || !one(manifest.cpu, arch)
    || (platform === "linux" ? !one(manifest.libc, "glibc") : manifest.libc !== undefined)) {
    return fail("platform_mismatch");
  }
  const integrity = metadata(join(root, "integrity.json"));
  if (Object.keys(integrity).sort().join(",") !== "sha256,target,version"
    || integrity.version !== version || integrity.target !== target
    || typeof integrity.sha256 !== "string" || !/^[a-f0-9]{64}$/.test(integrity.sha256)) {
    return fail("invalid_integrity");
  }
  const binary = join(root, "bin", platform === "win32" ? "nexus.exe" : "nexus");
  if (!executable(binary, platform) || digest(binary) !== integrity.sha256) return fail("integrity_mismatch");
  return Object.freeze({ name, version, target, binary, sha256: integrity.sha256, platform });
}

function compatibilityPath(packageRoot, selected) {
  return join(packageRoot, "native", selected.target, selected.platform === "win32" ? "nexus.exe" : "nexus");
}
function verifiedCompatibility(path, selected) {
  if (!executable(path, selected.platform)) return false;
  try { return digest(path) === selected.sha256; } catch { return false; }
}

/** Explicit override is intentional; a missing npm platform dependency never falls back to Cargo. */
export function resolveNativeBinary({ packageRoot, env = process.env, ...host }) {
  if (env.NEXUS_NATIVE_BIN) {
    let override;
    try { override = realpathSync(resolve(env.NEXUS_NATIVE_BIN)); }
    catch { return fail("invalid_override"); }
    if (!executable(override, host.platform ?? process.platform)) return fail("invalid_override");
    return override;
  }
  const selected = selectedNativePackage({ packageRoot, ...host });
  const compatibility = compatibilityPath(packageRoot, selected);
  // A fresh --ignore-scripts install can execute the selected dependency directly. Never execute
  // an old compatibility file whose bytes fail the selected exact-version package's digest.
  return verifiedCompatibility(compatibility, selected) ? compatibility : selected.binary;
}

/** Preserve the old updater's captured facade/native/<target> pathname by replacing its inode. */
export function materializeNativeBinary({
  packageRoot, operations = { linkSync, copyFileSync, renameSync }, ...host
}) {
  const selected = selectedNativePackage({ packageRoot, ...host });
  const compatibility = compatibilityPath(packageRoot, selected);
  if (verifiedCompatibility(compatibility, selected)) return compatibility;
  const root = realpathSync(packageRoot);
  for (const directory of [join(root, "native"), join(root, "native", selected.target)]) {
    try { mkdirSync(directory); } catch (error) { if (error.code !== "EEXIST") throw error; }
    if (!lstatSync(directory).isDirectory() || lstatSync(directory).isSymbolicLink()) return fail("invalid_native_directory");
  }
  const temporary = join(dirname(compatibility), `.nexus-${randomUUID()}.tmp`);
  let fd;
  try {
    try { operations.linkSync(selected.binary, temporary); }
    catch (error) {
      if (error.code !== "EXDEV") throw error;
      operations.copyFileSync(selected.binary, temporary, constants.COPYFILE_EXCL);
    }
    if (!executable(temporary, selected.platform) || digest(temporary) !== selected.sha256) return fail("integrity_mismatch");
    fd = openSync(temporary, "r+"); fsyncSync(fd); closeSync(fd); fd = undefined;
    // Never copy into/truncate the old file: an old updater or daemon can still execute its inode.
    operations.renameSync(temporary, compatibility);
    if (!verifiedCompatibility(compatibility, selected)) return fail("integrity_mismatch");
    return compatibility;
  } catch (error) {
    if (error instanceof NativePackageError) throw error;
    return fail("materialization_failed");
  } finally {
    if (fd !== undefined) closeSync(fd);
    try { unlinkSync(temporary); } catch { /* Exclusive temporary may already have been renamed. */ }
  }
}

import {
  accessSync, chmodSync, closeSync, constants, copyFileSync, cpSync, fstatSync, fsyncSync, linkSync,
  lstatSync, mkdirSync, openSync, readFileSync, readdirSync, readSync, realpathSync, renameSync, rmSync, unlinkSync,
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

// Rebuild the exact inventory from disk. Neither extra files nor links are covered
// by a normal sha256sum --check, and no paths from a manifest should be followed.
export function acpChecksums(root) {
  if (!lstatSync(root).isDirectory()) return fail("acp_integrity_mismatch");
  const required = ["manifest.json", "bin/codex-acp.mjs", "bin/claude-agent-acp.mjs"];
  const paths = [];
  for (const path of readdirSync(root)) {
    if (path === "bin" && lstatSync(join(root, path)).isDirectory()) {
      for (const name of readdirSync(join(root, path))) paths.push("bin/" + name);
    } else {
      paths.push(path);
    }
  }
  if (!required.every(path => paths.includes(path))) return fail("acp_integrity_mismatch");
  return paths.sort().map(path => {
    const file = join(root, path);
    if (!lstatSync(file).isFile()) return fail("acp_integrity_mismatch");
    if (path === "SHA256SUMS") return "";
    if (!required.includes(path) && !/^LICENSE-[@a-zA-Z0-9._-]+$/.test(path)) return fail("acp_integrity_mismatch");
    return `${digest(file)}  ${path}\n`;
  }).join("");
}

export function verifiedAcp(root, expected) {
  try {
    const checksums = acpChecksums(root);
    return createHash("sha256").update(checksums).digest("hex") === expected
      && digest(join(root, "SHA256SUMS")) === expected;
  } catch { return false; }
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
  if (Object.keys(integrity).sort().join(",") !== "acpSha256,sha256,target,version"
    || integrity.version !== version || integrity.target !== target
    || typeof integrity.acpSha256 !== "string" || !/^[a-f0-9]{64}$/.test(integrity.acpSha256)
    || typeof integrity.sha256 !== "string" || !/^[a-f0-9]{64}$/.test(integrity.sha256)) {
    return fail("invalid_integrity");
  }
  const binary = join(root, "bin", platform === "win32" ? "nexus.exe" : "nexus");
  if (!executable(binary, platform) || digest(binary) !== integrity.sha256) return fail("integrity_mismatch");
  const acp = join(root, "acp");
  if (!verifiedAcp(acp, integrity.acpSha256)) return fail("acp_integrity_mismatch");
  return Object.freeze({ name, version, target, binary, sha256: integrity.sha256, platform,
    acp, acpSha256: integrity.acpSha256, packageDir: root });
}

function mirrorDirectoryAtomic(srcDir, destDir) {
  const srcStat = lstatSync(srcDir, { throwIfNoEntry: false });
  if (!srcStat || !srcStat.isDirectory() || srcStat.isSymbolicLink()) return;
  const tmpDir = join(dirname(destDir), `.${destDir.split(/[\\/]/).pop()}.${randomUUID()}.tmp`);
  const prevDir = join(dirname(destDir), `.${destDir.split(/[\\/]/).pop()}.${randomUUID()}.prev`);
  let movedPrev = false;
  try {
    cpSync(srcDir, tmpDir, { recursive: true, force: false, errorOnExist: true });
    const existing = lstatSync(destDir, { throwIfNoEntry: false });
    if (existing) {
      renameSync(destDir, prevDir);
      movedPrev = true;
    }
    try {
      renameSync(tmpDir, destDir);
    } catch (error) {
      if (movedPrev) {
        try { renameSync(prevDir, destDir); } catch { /* best-effort rollback */ }
      }
      throw error;
    }
    if (movedPrev) rmSync(prevDir, { recursive: true, force: true });
  } finally {
    rmSync(tmpDir, { recursive: true, force: true });
  }
}

function mirrorOptionalSubsystems(selected, compatibilityDir) {
  const suffix = selected.platform === "win32" ? ".exe" : "";
  for (const binName of [
    `nexus-identities${suffix}`,
    `nexus-mcp-hub${suffix}`,
    `pact-memory-mcp${suffix}`,
    `nexus-accounts${suffix}`,
  ]) {
    const src = join(selected.packageDir, "bin", binName);
    const stat = lstatSync(src, { throwIfNoEntry: false });
    if (stat && stat.isFile() && !stat.isSymbolicLink()) {
      const dest = join(compatibilityDir, binName);
      const tmp = join(compatibilityDir, `.${binName}.${randomUUID()}.tmp`);
      try {
        copyFileSync(src, tmp, constants.COPYFILE_EXCL);
        if (selected.platform !== "win32") chmodSync(tmp, 0o755);
        renameSync(tmp, dest);
      } finally {
        try { unlinkSync(tmp); } catch { /* already renamed */ }
      }
    }
  }
  mirrorDirectoryAtomic(join(selected.packageDir, "share"), join(compatibilityDir, "share"));
  // Mirror bundled plugins/ both inside compatibilityDir (for provision-runtime.mjs) and as a
  // sibling of compatibilityDir (native/plugins/) so nexus's current_exe().parent().parent()/plugins
  // auto-registration discovers bundled plugins on any fresh NEXUS_HOME.
  const srcPlugins = join(selected.packageDir, "plugins");
  mirrorDirectoryAtomic(srcPlugins, join(compatibilityDir, "plugins"));
  mirrorDirectoryAtomic(srcPlugins, join(dirname(compatibilityDir), "plugins"));
}

function compatibilityPath(packageRoot, selected) {
  return join(packageRoot, "native", selected.target, selected.platform === "win32" ? "nexus.exe" : "nexus");
}
function verifiedCompatibility(path, selected) {
  if (!executable(path, selected.platform)) return false;
  try {
    return digest(path) === selected.sha256 && verifiedAcp(join(dirname(path), "acp"), selected.acpSha256);
  } catch { return false; }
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
  if (verifiedCompatibility(compatibility, selected)) {
    mirrorOptionalSubsystems(selected, dirname(compatibility));
    return compatibility;
  }
  const root = realpathSync(packageRoot);
  for (const directory of [join(root, "native"), join(root, "native", selected.target)]) {
    try { mkdirSync(directory); } catch (error) { if (error.code !== "EEXIST") throw error; }
    if (!lstatSync(directory).isDirectory() || lstatSync(directory).isSymbolicLink()) return fail("invalid_native_directory");
  }
  const temporary = join(dirname(compatibility), `.nexus-${randomUUID()}.tmp`);
  const acp = join(dirname(compatibility), "acp");
  const staged = temporary + ".acp";
  const backup = temporary + ".previous";
  let fd;
  try {
    try { operations.linkSync(selected.binary, temporary); }
    catch (error) {
      if (error.code !== "EXDEV") throw error;
      operations.copyFileSync(selected.binary, temporary, constants.COPYFILE_EXCL);
    }
    if (!executable(temporary, selected.platform) || digest(temporary) !== selected.sha256) return fail("integrity_mismatch");
    fd = openSync(temporary, "r+"); fsyncSync(fd); closeSync(fd); fd = undefined;
    cpSync(selected.acp, staged, { recursive: true, force: false, errorOnExist: true });
    if (!verifiedAcp(staged, selected.acpSha256)) return fail("acp_integrity_mismatch");
    const previous = lstatSync(acp, { throwIfNoEntry: false });
    if (previous && !previous.isDirectory()) return fail("invalid_native_directory");
    if (previous) renameSync(acp, backup);
    let installed = false;
    try {
      renameSync(staged, acp);
      installed = true;
      // Commit the new runtime by atomically replacing the captured binary inode.
      operations.renameSync(temporary, compatibility);
    } catch (error) {
      if (installed) rmSync(acp, { recursive: true, force: true });
      if (previous) renameSync(backup, acp);
      throw error;
    }
    if (previous) rmSync(backup, { recursive: true, force: true });
    mirrorOptionalSubsystems(selected, dirname(compatibility));
    return compatibility;
  } catch (error) {
    if (error instanceof NativePackageError) throw error;
    return fail("materialization_failed");
  } finally {
    if (fd !== undefined) closeSync(fd);
    try { unlinkSync(temporary); } catch { /* Exclusive temporary may already have been renamed. */ }
    rmSync(staged, { recursive: true, force: true });
  }
}

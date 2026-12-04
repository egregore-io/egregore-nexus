import {
  closeSync, constants, fstatSync, lstatSync, openSync, readFileSync,
  statSync, writeFileSync,
} from "node:fs";
import { basename, isAbsolute, join } from "node:path";

const marker = " # Egregore Nexus npm PATH";

export function persistNpmPath({ platform, shell, prefix, home, uid, nodeBin }) {
  if (platform !== "linux" && platform !== "darwin") return false;
  if (!uid || !home || !prefix || !isAbsolute(home) || !isAbsolute(prefix)) return false;
  if (/[:\r\n]/.test(prefix) || statSync(home).uid !== uid) return false;

  const shellName = basename(shell ?? "");
  const profiles = shellName === "bash"
    ? [".bashrc", bashLoginProfile(home)]
    : shellName === "zsh" ? [".zshrc"] : [];
  if (profiles.length === 0) return false;

  const bin = join(prefix, "bin");
  const quoted = quote(bin);
  const nodeFallback = nodeBin && nodeBin !== bin && isAbsolute(nodeBin) && !/[:\r\n]/.test(nodeBin)
    ? `; if ! command -v node >/dev/null 2>&1; then export PATH="\${PATH:+$PATH:}"${quote(nodeBin)}; fi`
    : "";
  const line = `case ":\${PATH-}:" in *:${quoted}:*) ;; *) export PATH=${quoted}"\${PATH:+:$PATH}";; esac${nodeFallback}${marker}`;
  return profiles.map(profile => appendProfile(join(home, profile), line, uid)).every(Boolean);
}

function quote(path) {
  return "'" + path.replaceAll("'", "'\"'\"'") + "'";
}

function bashLoginProfile(home) {
  for (const profile of [".bash_profile", ".bash_login"]) {
    try {
      lstatSync(join(home, profile));
      return profile;
    } catch (error) {
      if (error.code !== "ENOENT") throw error;
    }
  }
  return ".profile";
}

function appendProfile(path, line, uid) {
  let fd;
  try {
    // Do not follow symlinks or modify profiles owned by another account.
    const flags = constants.O_RDWR | constants.O_APPEND | constants.O_CREAT |
      constants.O_NOFOLLOW | constants.O_NONBLOCK;
    fd = openSync(path, flags, 0o644);
    const stat = fstatSync(fd);
    if (!stat.isFile() || stat.uid !== uid || stat.nlink !== 1 || stat.size > 1024 * 1024 ||
        (stat.mode & 0o022)) return false;
    const current = lstatSync(path);
    if (current.dev !== stat.dev || current.ino !== stat.ino) return false;
    const content = readFileSync(fd, "utf8");
    if (!content.split("\n").includes(line)) writeFileSync(fd, "\n" + line + "\n");
    return true;
  } catch (error) {
    if (["EACCES", "EISDIR", "ELOOP", "ENOENT", "EROFS"].includes(error.code)) return false;
    throw error;
  } finally {
    if (fd !== undefined) closeSync(fd);
  }
}

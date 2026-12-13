import { constants } from "node:fs";
import { link, open, unlink } from "node:fs/promises";
import { randomBytes } from "node:crypto";
import { basename, dirname, join } from "node:path";

/**
 * Publish owner-mode bytes without replacing an existing destination.
 *
 * Defaults preserve the recording manifest's wx/0600 + file-sync behavior. A
 * caller whose existing policy does not sync files can opt out. Atomic mode
 * writes the same bytes to one exclusive sibling, then links the complete file
 * into place. Strict directory sync is an explicit POSIX-only policy; ordinary
 * Gateway callers do not acquire it implicitly.
 *
 * The caller owns parent-path validation/creation. Mode 0600 is not a Windows
 * ACL qualification. Any error after publication may leave the destination in
 * place; do not delete it or replay automatically. Only owned temporary names
 * are removed here.
 */
export async function writePrivateFileExclusive(path, content, {
  atomic = false,
  syncFile = true,
  syncDirectory = false,
} = {}) {
  if (syncDirectory && (process.platform === "win32"
      || typeof constants.O_DIRECTORY !== "number" || typeof constants.O_NOFOLLOW !== "number")) {
    throw Object.assign(new Error("strict directory sync is unsupported"), { code: "ENOTSUP" });
  }
  const directory = dirname(path);
  const target = atomic
    ? join(directory, `.${basename(path)}.${process.pid}.${randomBytes(12).toString("hex")}.tmp`)
    : path;
  let directoryHandle;
  let temporaryCreated = false;
  try {
    if (syncDirectory) {
      directoryHandle = await open(directory, constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOFOLLOW);
    }
    const file = await open(target, "wx", 0o600);
    temporaryCreated = atomic;
    try {
      await file.writeFile(content);
      if (syncFile) await file.sync();
    } finally {
      await file.close();
    }
    if (atomic) {
      await link(target, path);
      await unlink(target);
      temporaryCreated = false;
    }
    if (directoryHandle) await directoryHandle.sync();
  } finally {
    try {
      if (temporaryCreated) await unlink(target);
    } finally {
      if (directoryHandle) await directoryHandle.close();
    }
  }
}

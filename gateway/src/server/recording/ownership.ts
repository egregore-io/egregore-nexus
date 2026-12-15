import { spawn } from "node:child_process";
import { RecordingError } from "./config";
import { emitGatewayLog, MAX_STDERR_TAIL_BYTES, truncateStderrTail } from "../logging/nexusLogsDb";

export interface RecordingRootOwner {
  (): Promise<void>;
  readonly lost: Promise<void>;
  assertHeld(): void;
}

// Embedded so the headless bundle carries the helper without another package
// artifact. Isolated configured Python uses only stdlib; no PACT or SDK imports.
// stdin EOF releases the transaction after a Gateway crash. An unexpected helper
// death fences the manager; surviving native writers retain their own OS locks.
const helper = String.raw`
import os, sqlite3, stat, sys, threading, time
from pathlib import Path

class FenceError(Exception):
    pass

_SQLITE_BUSY = getattr(sqlite3, 'SQLITE_BUSY', 5)
_SQLITE_LOCKED = getattr(sqlite3, 'SQLITE_LOCKED', 6)

def _is_lock_busy(error):
    if not isinstance(error, sqlite3.OperationalError):
        return False
    code = getattr(error, 'sqlite_errorcode', None)
    if type(code) is int:
        return (code & 0xff) in (_SQLITE_BUSY, _SQLITE_LOCKED)
    return str(error).strip().lower() in ('database is locked', 'database table is locked')

def check(path, directory=False):
    info = path.lstat()
    if stat.S_ISLNK(info.st_mode) or not (stat.S_ISDIR(info.st_mode) if directory else stat.S_ISREG(info.st_mode)):
        raise FenceError('recording_permissions_invalid')
    if os.name == 'posix' and (info.st_uid != os.getuid() or info.st_mode & 0o077):
        raise FenceError('recording_permissions_invalid')
    if not directory and info.st_nlink != 1:
        raise FenceError('recording_permissions_invalid')
    return info.st_dev, info.st_ino

root = Path(sys.argv[1])
path = root / '.gateway-owner.sqlite3'
connection = None
try:
    root_identity = check(root, True)
    for suffix in ('', '-journal', '-wal', '-shm'):
        candidate = Path(str(path) + suffix)
        if candidate.exists() or candidate.is_symlink():
            check(candidate)
    try:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        identity = check(path)
    else:
        try:
            info = os.fstat(fd)
            identity = info.st_dev, info.st_ino
            os.fsync(fd)
        finally:
            os.close(fd)
    if check(path) != identity or check(root, True) != root_identity:
        raise FenceError('recording_root_owner_changed')
    connection = sqlite3.connect(path, timeout=0, isolation_level=None)
    deadline = time.monotonic() + 1.0
    while True:
        try:
            connection.execute('BEGIN EXCLUSIVE')
            break
        except sqlite3.OperationalError as error:
            if not _is_lock_busy(error):
                raise
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise
            if check(path) != identity or check(root, True) != root_identity:
                raise FenceError('recording_root_owner_changed')
            time.sleep(min(0.05, remaining))
    if check(path) != identity:
        raise FenceError('recording_root_owner_changed')
except Exception as error:
    if connection is not None:
        connection.close()
    code = str(error) if isinstance(error, FenceError) else (
        'recording_root_owned_or_abandoned' if _is_lock_busy(error)
        else 'recording_root_lock_invalid')
    print(code, flush=True)
    sys.exit(1)

finished = threading.Event()
def watch_parent():
    # Only EOF is a release request. A pipe read works on POSIX and Windows.
    # Raw descriptor reads avoid a daemon thread holding Python's buffered-IO
    # finalization lock when the main thread exits after an inode check failure.
    while os.read(0, 1):
        pass
    finished.set()
threading.Thread(target=watch_parent, daemon=True).start()
print('ready', flush=True)
try:
    while not finished.wait(0.1):
        if check(path) != identity or check(root, True) != root_identity:
            raise FenceError('recording_root_owner_changed')
finally:
    connection.close()
`;

export async function acquireKernelFence(root: string, python: string, signal?: AbortSignal): Promise<RecordingRootOwner> {
  if (signal?.aborted) throw new RecordingError("recording_root_lock_cancelled");
  const env: NodeJS.ProcessEnv = { ...process.env, PYTHONUNBUFFERED: "1" };
  delete env.PYTHONPATH; delete env.PYTHONHOME;
  const child = spawn(python, ["-I", "-u", "-c", helper, root], { cwd: root, env, stdio: ["pipe", "pipe", "pipe"], shell: false });
  let alive = true; let releasing = false;
  let stderrRing: Buffer = Buffer.alloc(0);
  let lose!: () => void;
  const lost = new Promise<void>(resolve => { lose = resolve; });
  const closed = new Promise<void>(resolve => child.once("close", (code, signal) => {
    alive = false;
    if (!releasing) {
      emitGatewayLog({
        level: "error",
        event: "recording.fence.exit",
        summary: `recording root kernel fence exited unexpectedly (code=${code ?? "null"} signal=${signal ?? "none"})`,
        outcome: "fail",
        error: {
          kind: "fence_exit",
          code: "recording_root_owner_lost",
          message: `kernel fence exited with code=${code ?? "null"} signal=${signal ?? "none"}`,
          exit_code: code,
          signal,
          stderr_tail: truncateStderrTail(stderrRing.toString("utf8")),
        },
        data: { pid: child.pid ?? null },
      });
      lose();
    }
    resolve();
  }));
  // Never forward interpreter diagnostics to HTTP callers; retain bounded scrubbed tail for logs.db only.
  child.stderr.on("data", (chunk: Buffer) => {
    if (chunk.length > 0) {
      const combined = stderrRing.length > 0 ? Buffer.concat([stderrRing, chunk]) : chunk;
      const maxKeep = MAX_STDERR_TAIL_BYTES * 2;
      stderrRing = combined.length > maxKeep ? combined.subarray(combined.length - maxKeep) : combined;
    }
  });
  child.stdin.on("error", () => child.kill("SIGKILL"));
  let rejectReady!: (error: Error) => void;
  const cancel = () => { rejectReady?.(new RecordingError("recording_root_lock_cancelled")); child.kill("SIGKILL"); };
  signal?.addEventListener("abort", cancel, { once: true });
  child.on("error", () => {
    alive = false; lose(); rejectReady?.(new RecordingError("recording_root_lock_unavailable"));
  });
  try {
    await new Promise<void>((resolve, reject) => {
      let output = ""; let settled = false;
      const finish = (error?: Error) => {
        if (settled) return; settled = true; clearTimeout(timeout);
        if (error) reject(error); else resolve();
      };
      rejectReady = error => finish(error);
      const timeout = setTimeout(() => finish(new RecordingError("recording_root_lock_unavailable")), 5_000);
      child.once("close", () => finish(new RecordingError("recording_root_lock_unavailable")));
      child.stdout.on("data", chunk => {
        if (settled) { child.kill("SIGKILL"); return; }
        output += String(chunk);
        if (output.length > 1024) { finish(new RecordingError("recording_root_lock_invalid")); return; }
        if (!output.endsWith("\n")) return;
        const code = output.trim();
        if (code === "ready") finish();
        else finish(new RecordingError([
          "recording_permissions_invalid", "recording_root_owner_changed", "recording_root_owned_or_abandoned",
          "recording_root_lock_invalid",
        ].includes(code) ? code : "recording_root_lock_invalid"));
      });
    });
  } catch (error) { releasing = true; child.kill("SIGKILL"); await closed; throw error; }
  finally { signal?.removeEventListener("abort", cancel); }
  let release: Promise<void> | undefined;
  return Object.assign(() => release ??= (async () => {
    releasing = true; child.stdin.end();
    const kill = setTimeout(() => child.kill("SIGKILL"), 5_000);
    try { await closed; } finally { clearTimeout(kill); }
  })(), { lost, assertHeld() { if (!alive || releasing) throw new RecordingError("recording_root_owner_lost"); } });
}

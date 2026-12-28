import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { RecordingError, type RecordingConfig } from "./config";
import { emitGatewayLog, MAX_STDERR_TAIL_BYTES, truncateStderrTail } from "../logging/nexusLogsDb";

const MAX_FRAME = 8 * 1024 * 1024;
interface Pending { resolve(value: unknown): void; reject(error: Error): void; timer: NodeJS.Timeout }
export interface WorkerOptions {
  spawn?: typeof spawn; requestMs?: number; closeMs?: number;
  module?: "service" | "pipeline_service" | "hook_service";
}

/** Owns the process until 'close', including stdio and every pending request. */
export class RecorderProcess {
  private readonly child: ChildProcessWithoutNullStreams;
  private readonly pending = new Map<string, Pending>();
  private buffer = Buffer.alloc(0);
  private stderrRing: Buffer = Buffer.alloc(0);
  private sequence = 0;
  private stopping = false;
  private failed = false;
  private closing?: Promise<void>;
  readonly closed: Promise<void>;
  exited = false;

  constructor(config: RecordingConfig, private readonly readOnly: boolean, private readonly options: WorkerOptions = {}) {
    const module = options.module ?? "service";
    if (module !== "service" && module !== "pipeline_service" && module !== "hook_service") throw new RecordingError("recording_worker_module_invalid");
    const useBinary = Boolean(config.binary) && module === "hook_service";
    if (!useBinary && !config.python) {
      throw new RecordingError("recording_worker_module_unsupported");
    }
    const env: NodeJS.ProcessEnv = { ...process.env, PYTHONUNBUFFERED: "1" };
    delete env.PYTHONPATH; delete env.PYTHONHOME;
    const cmd = useBinary ? config.binary! : config.python;
    const args = useBinary
      ? [module, "--root", config.root, ...(readOnly ? ["--read-only"] : [])]
      : ["-I", "-m", `nexus_pact_recorder.${module}`, "--root", config.root, ...(readOnly ? ["--read-only"] : [])];
    this.child = (options.spawn ?? spawn)(cmd, args,
      { env, shell: false, windowsHide: true, stdio: ["pipe", "pipe", "pipe"], cwd: config.root }) as ChildProcessWithoutNullStreams;
    this.closed = new Promise(resolve => this.child.once("close", (code, signal) => {
      if (!this.stopping || (code !== 0 && code !== null)) {
        emitGatewayLog({
          level: "error",
          event: "recording.worker.exit",
          summary: `recorder worker (${module}) exited (code=${code ?? "null"} signal=${signal ?? "none"})`,
          outcome: "fail",
          error: {
            kind: "worker_exit",
            code: "recording_worker_closed",
            message: `worker ${module} exited with code=${code ?? "null"} signal=${signal ?? "none"}`,
            exit_code: code,
            signal,
            stderr_tail: truncateStderrTail(this.stderrRing.toString("utf8")),
          },
          data: { module, read_only: readOnly, pid: this.child.pid ?? null },
        });
      }
      this.exited = true; this.rejectAll(new RecordingError("recording_worker_closed")); resolve();
    }));
    this.child.on("error", (err) => {
      emitGatewayLog({
        level: "error",
        event: "recording.worker.exit",
        summary: `recorder worker (${module}) spawn error`,
        outcome: "fail",
        error: {
          kind: "spawn_error",
          code: "recording_worker_unavailable",
          message: err instanceof Error ? err.message : String(err),
        },
        data: { module, read_only: readOnly },
      });
      this.failed = true; this.rejectAll(new RecordingError("recording_worker_unavailable"));
    });
    this.child.stdin.on("error", () => this.rejectAll(new RecordingError("recording_worker_closed")));
    // Protocol-only stdout; retain only a bounded, secret-scrubbed stderr tail for logs.db.
    this.child.stderr.on("data", (chunk: Buffer) => {
      if (chunk.length > 0) {
        const combined = this.stderrRing.length > 0 ? Buffer.concat([this.stderrRing, chunk]) : chunk;
        const maxKeep = MAX_STDERR_TAIL_BYTES * 2;
        this.stderrRing = combined.length > maxKeep ? combined.subarray(combined.length - maxKeep) : combined;
      }
    });
    this.child.stdout.on("data", (chunk: Buffer) => this.receive(chunk));
  }

  request(op: string, fields: Record<string, unknown> = {}): Promise<unknown> {
    if (this.exited || this.failed || (this.stopping && op !== "close")) return Promise.reject(new RecordingError("recording_worker_closed"));
    if (this.pending.size >= 8) return Promise.reject(new RecordingError("recording_worker_busy", 429));
    const id = String(++this.sequence);
    const frame = JSON.stringify({ version: 1, request_id: id, op, ...fields }) + "\n";
    if (Buffer.byteLength(frame) > MAX_FRAME) return Promise.reject(new RecordingError("recording_frame_too_large", 413));
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(id); this.failed = true;
        reject(new RecordingError("recording_worker_timeout")); this.child.kill("SIGKILL");
      }, this.options.requestMs ?? 35_000);
      this.pending.set(id, { resolve, reject, timer });
      this.child.stdin.write(frame, error => {
        if (error) { const entry = this.pending.get(id); if (entry) { clearTimeout(entry.timer); this.pending.delete(id); reject(new RecordingError("recording_worker_closed")); } }
      });
    });
  }

  close(): Promise<void> {
    if (this.closing) return this.closing;
    this.stopping = true;
    this.closing = (async () => {
      if (this.exited) return;
      const kill = setTimeout(() => this.child.kill("SIGKILL"), this.options.closeMs ?? 5_000);
      try {
        if (!this.readOnly && !this.failed) await this.request("close").catch(() => undefined);
        this.child.stdin.end();
        await this.closed;
      } finally { clearTimeout(kill); }
    })();
    return this.closing;
  }

  /** Cancellation is not a detached promise race: retain ownership until close. */
  terminate(): Promise<void> {
    this.stopping = true; this.failed = true;
    if (!this.exited) this.child.kill("SIGKILL");
    return this.closed;
  }

  private rejectAll(error: Error) {
    for (const entry of this.pending.values()) { clearTimeout(entry.timer); entry.reject(error); }
    this.pending.clear();
  }

  private receive(chunk: Buffer) {
    if (this.failed) return;
    this.buffer = Buffer.concat([this.buffer, chunk]);
    try {
      let newline: number;
      while ((newline = this.buffer.indexOf(10)) >= 0) {
        if (newline + 1 > MAX_FRAME) throw new Error();
        const message = JSON.parse(this.buffer.subarray(0, newline).toString("utf8"));
        this.buffer = this.buffer.subarray(newline + 1);
        const entry = this.pending.get(message.request_id);
        if (!entry || message.version !== 1 || typeof message.ok !== "boolean") throw new Error();
        clearTimeout(entry.timer); this.pending.delete(message.request_id);
        if (message.ok) entry.resolve(message.result);
        else entry.reject(new RecordingError(typeof message.error?.code === "string" && /^[a-z_]{1,80}$/.test(message.error.code) ? message.error.code : "recording_worker_failure"));
      }
      if (this.buffer.length > MAX_FRAME) throw new Error();
    } catch {
      this.failed = true; this.rejectAll(new RecordingError("recording_protocol_invalid")); this.child.kill("SIGKILL");
    }
  }
}

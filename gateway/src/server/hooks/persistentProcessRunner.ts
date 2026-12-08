import { spawn } from "node:child_process";
import type { ChildProcessWithoutNullStreams } from "node:child_process";
import { randomBytes } from "node:crypto";
import { isAbsolute } from "node:path";
import { TextDecoder } from "node:util";

import type { ProcessingRequest } from "@shared/types";
import {
  parseProcessingRequest, prepareProcessing, ProcessingAdapterError, PROCESSING_MAX_FRAME_BYTES,
  type ProcessingFailureReason,
} from "./processingAdapter";

export const PROCESSING_BATCH_PROTOCOL = "nexus.processing.batch/v1" as const;
export const PROCESSING_CONTROL_PROTOCOL = "nexus.processing.control/v1" as const;

type FailureCode = ConstructorParameters<typeof ProcessingAdapterError>[0];
const FAILURE_CODES = new Set<FailureCode>([
  "unavailable", "backpressure", "invalid_request", "invalid_result", "identity_mismatch",
  "integrity_failure", "input_rejected",
]);
const MAX_QUEUE = 16;
const MAX_DIAGNOSTICS = 64 * 1024;

export type WorkerCloseMode = "cancel" | "finalize";
const FINALIZER_TIMEOUT_MS = 5_000;

function signalWorkerGroup(pid: number, signal: NodeJS.Signals | 0): boolean {
  try { return process.kill(-pid, signal); }
  catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ESRCH") return false;
    throw new ProcessingAdapterError("unavailable", "child_exit");
  }
}

export interface PersistentProcessRunnerOptions {
  /** Qualified executable and exact arguments. No shell or inherited environment. */
  command: readonly string[];
  generation: string;
  timeoutMs?: number;
  /** Explicitly allowlisted environment values; operator credentials are never inherited. */
  env?: Readonly<Record<string, string>>;
}

interface Call {
  request?: ProcessingRequest;
  wireRequest?: ProcessingRequest;
  batchRequests?: ProcessingRequest[];
  batchCheckpoint?: string;
  control?: { op: "release_agent"; agentId: string };
  wireRequestId?: string;
  frame: Buffer;
  resolve: (value: unknown) => void;
  reject: (error: ProcessingAdapterError) => void;
  signal?: AbortSignal;
  abort?: () => void;
  timer?: ReturnType<typeof setTimeout>;
  validating?: boolean;
  written?: Promise<void>;
}

/** JSON.parse discards duplicate keys. Protocol frames must not do so. */
function strictJson(source: string): unknown {
  let index = 0;
  const whitespace = () => { while (/^[\x20\t\r\n]$/.test(source[index] ?? "")) index++; };
  const string = (): string => {
    const expression = /"(?:[^"\\\u0000-\u001f]|\\(?:["\\/bfnrt]|u[0-9a-fA-F]{4}))*"/y;
    expression.lastIndex = index;
    const match = expression.exec(source);
    if (!match) throw new ProcessingAdapterError("invalid_result");
    index = expression.lastIndex;
    return JSON.parse(match[0]) as string;
  };
  const value = (depth: number): unknown => {
    if (depth > 64) throw new ProcessingAdapterError("invalid_result");
    whitespace();
    if (source[index] === '"') return string();
    if (source[index] === "{") {
      index++; whitespace(); const object: Record<string, unknown> = Object.create(null);
      if (source[index] === "}") { index++; return object; }
      for (;;) {
        const key = string(); whitespace();
        if (source[index++] !== ":" || Object.hasOwn(object, key)) throw new ProcessingAdapterError("invalid_result");
        object[key] = value(depth + 1); whitespace();
        const separator = source[index++];
        if (separator === "}") return object;
        if (separator !== ",") throw new ProcessingAdapterError("invalid_result");
        whitespace();
      }
    }
    if (source[index] === "[") {
      index++; whitespace(); const array: unknown[] = [];
      if (source[index] === "]") { index++; return array; }
      for (;;) {
        array.push(value(depth + 1)); whitespace(); const separator = source[index++];
        if (separator === "]") return array;
        if (separator !== ",") throw new ProcessingAdapterError("invalid_result");
      }
    }
    const expression = /(?:null|true|false|-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?)/y;
    expression.lastIndex = index; const match = expression.exec(source);
    if (!match) throw new ProcessingAdapterError("invalid_result");
    index = expression.lastIndex; return JSON.parse(match[0]) as unknown;
  };
  const result = value(0); whitespace();
  if (index !== source.length) throw new ProcessingAdapterError("invalid_result");
  return result;
}

/** One bounded, serial POSIX worker. The owner must await closed before replacing it.
 * All failure paths fence and join the actual child; diagnostics are counted, never exposed.
 * A dedicated process group also terminates ordinary descendants retaining pipes.
 * This is not a sandbox against code deliberately escaping its process group.
 * Windows is not qualified: a Job Object equivalent is required before enabling it.
 * Each dispatched callback sees a private opaque requestId (worker nonce + safe
 * integer counter), never the caller's attempt ID. Stable work is invocationId.
 * Only requestId changes on the wire; responses are validated against that wire
 * identity before remapping and revalidation against the original caller request.
 * Caller IDs may repeat. No attempt-ID ledger is retained; exhaustion retires the
 * worker rather than wrapping the counter or reusing a wire attempt identity.
 * Private failure envelopes are checked against wire identity before their code
 * becomes a secret-free ProcessingAdapterError; error envelopes are not returned.
 */
export class PersistentProcessRunner {
  readonly closed: Promise<void>;
  private readonly child: ChildProcessWithoutNullStreams;
  private readonly generation: string;
  private readonly timeoutMs: number;
  private readonly attemptNonce = randomBytes(16).toString("hex");
  private attemptCounter = 0;
  private readonly queue: Call[] = [];
  private active?: Call;
  private frame?: Buffer;
  private frameBytes = 0;
  private diagnosticBytes = 0;
  private fenced = false;
  private joined = false;
  private finalization?: Promise<void>;
  private failures: { call: Call; code: FailureCode; reason?: ProcessingFailureReason }[] = [];
  private join!: () => void;

  constructor(options: PersistentProcessRunnerOptions) {
    const timeout = options.timeoutMs ?? 30_000;
    if (process.platform === "win32" || !options.command.length || !isAbsolute(options.command[0]!)
      || options.command.some(argument => typeof argument !== "string" || argument.includes("\0"))
      || typeof options.generation !== "string" || !options.generation.trim()
      || Buffer.byteLength(options.generation) > 4096 || /[\u0000-\u001f\u007f-\u009f]/u.test(options.generation)
      || !Number.isInteger(timeout) || timeout < 1 || timeout > 30_000
      || (options.env && Object.entries(options.env).some(([key, value]) => !/^[A-Za-z_][A-Za-z0-9_]*$/.test(key)
        || typeof value !== "string" || value.includes("\0")))) throw new ProcessingAdapterError("invalid_request", "invalid_request");
    this.generation = options.generation;
    this.timeoutMs = timeout;
    this.closed = new Promise(resolve => { this.join = resolve; });
    this.child = spawn(options.command[0]!, options.command.slice(1), {
      shell: false, detached: true, env: { ...options.env }, stdio: ["pipe", "pipe", "pipe"],
    });
    this.child.stdout.on("data", (chunk: Buffer) => this.read(chunk));
    this.child.stderr.on("data", (chunk: Buffer) => {
      this.diagnosticBytes += chunk.length;
      if (this.diagnosticBytes > MAX_DIAGNOSTICS) this.fence("invalid_result", "invalid_result");
    });
    this.child.on("error", () => this.fence("unavailable", this.child.pid ? "child_exit" : "spawn_failed"));
    this.child.stdin.on("error", () => this.fence("unavailable", "child_exit"));
    this.child.stdout.on("error", () => this.fence("unavailable", "child_exit"));
    this.child.stderr.on("error", () => this.fence("unavailable", "child_exit"));
    this.child.on("exit", code => {
      if (this.finalization && code === 0) return;
      this.fence(this.frameBytes ? "invalid_result" : "unavailable", this.frameBytes ? "invalid_result" : "child_exit");
    });
    this.child.on("close", () => {
      this.joined = true;
      this.join();
      for (const { call, code, reason } of this.failures.splice(0)) call.reject(new ProcessingAdapterError(code, reason));
    });
  }

  get pid(): number | undefined { return this.child.pid; }
  get alive(): boolean { return !this.fenced && !this.finalization && !this.joined; }

  invoke(raw: unknown, options: { signal?: AbortSignal } = {}): Promise<unknown> {
    if (!this.alive) return Promise.reject(new ProcessingAdapterError("unavailable", "writer_unavailable"));
    if (options.signal?.aborted) return Promise.reject(new ProcessingAdapterError("unavailable", "writer_unavailable"));
    let request: ProcessingRequest;
    let frame: Buffer;
    try {
      request = parseProcessingRequest(raw);
      if (request.generation !== this.generation) throw new ProcessingAdapterError("identity_mismatch", "identity_mismatch");
      frame = Buffer.from(`${JSON.stringify(request)}\n`, "utf8");
      if (frame.length > PROCESSING_MAX_FRAME_BYTES) throw new ProcessingAdapterError("invalid_request", "invalid_request");
    } catch (error) {
      return Promise.reject(error instanceof ProcessingAdapterError ? error : new ProcessingAdapterError("invalid_request", "invalid_request"));
    }
    if (this.queue.length + Number(!!this.active) >= MAX_QUEUE) return Promise.reject(new ProcessingAdapterError("backpressure", "backpressure"));
    return new Promise((resolve, reject) => {
      const call: Call = { request, frame, resolve, reject, signal: options.signal };
      call.abort = () => {
        if (this.active === call) this.fence("unavailable", "writer_unavailable");
        else {
          const index = this.queue.indexOf(call);
          if (index >= 0) {
            this.queue.splice(index, 1); this.cleanup(call); call.reject(new ProcessingAdapterError("unavailable", "writer_unavailable"));
          }
        }
      };
      call.signal?.addEventListener("abort", call.abort, { once: true });
      this.queue.push(call);
      this.dispatch();
    });
  }

  invokeBatch(raws: readonly unknown[], options: { signal?: AbortSignal; checkpoint?: string } = {}): Promise<unknown> {
    if (!this.alive) return Promise.reject(new ProcessingAdapterError("unavailable", "writer_unavailable"));
    if (options.signal?.aborted) return Promise.reject(new ProcessingAdapterError("unavailable", "writer_unavailable"));
    if (!Array.isArray(raws) || raws.length === 0) {
      return Promise.reject(new ProcessingAdapterError("invalid_request", "invalid_request"));
    }
    const checkpoint = options.checkpoint;
    if (checkpoint !== undefined && (typeof checkpoint !== "string" || Buffer.byteLength(checkpoint, "utf8") > 4096)) {
      return Promise.reject(new ProcessingAdapterError("invalid_request", "invalid_request"));
    }
    const batchRequests: ProcessingRequest[] = [];
    let frame: Buffer;
    try {
      let laneAgent: string | undefined;
      let laneSession: string | undefined;
      for (const raw of raws) {
        const parsed = parseProcessingRequest(raw);
        if (parsed.generation !== this.generation) {
          throw new ProcessingAdapterError("identity_mismatch", "identity_mismatch");
        }
        if (laneAgent === undefined) {
          laneAgent = parsed.binding.agentId;
          laneSession = parsed.binding.sessionId;
        } else if (parsed.binding.agentId !== laneAgent || parsed.binding.sessionId !== laneSession) {
          throw new ProcessingAdapterError("invalid_request", "invalid_request");
        }
        batchRequests.push(parsed);
      }
      frame = Buffer.from(
        `${JSON.stringify({
          protocol: PROCESSING_BATCH_PROTOCOL,
          requestId: "batch",
          generation: this.generation,
          events: batchRequests,
          ...(checkpoint !== undefined ? { checkpoint } : {}),
        })}\n`,
        "utf8",
      );
      if (frame.length > PROCESSING_MAX_FRAME_BYTES) {
        throw new ProcessingAdapterError("invalid_request", "invalid_request");
      }
    } catch (error) {
      return Promise.reject(
        error instanceof ProcessingAdapterError
          ? error
          : new ProcessingAdapterError("invalid_request", "invalid_request"),
      );
    }
    if (this.queue.length + Number(!!this.active) >= MAX_QUEUE) {
      return Promise.reject(new ProcessingAdapterError("backpressure", "backpressure"));
    }
    return new Promise((resolve, reject) => {
      const call: Call = {
        batchRequests,
        ...(checkpoint !== undefined ? { batchCheckpoint: checkpoint } : {}),
        frame,
        resolve,
        reject,
        signal: options.signal,
      };
      call.abort = () => {
        if (this.active === call) this.fence("unavailable", "writer_unavailable");
        else {
          const index = this.queue.indexOf(call);
          if (index >= 0) {
            this.queue.splice(index, 1); this.cleanup(call);
            call.reject(new ProcessingAdapterError("unavailable", "writer_unavailable"));
          }
        }
      };
      call.signal?.addEventListener("abort", call.abort, { once: true });
      this.queue.push(call);
      this.dispatch();
    });
  }

  invokeControl(
    op: "release_agent",
    agentId: string,
    options: { signal?: AbortSignal } = {},
  ): Promise<unknown> {
    if (!this.alive) return Promise.reject(new ProcessingAdapterError("unavailable", "writer_unavailable"));
    if (options.signal?.aborted) return Promise.reject(new ProcessingAdapterError("unavailable", "writer_unavailable"));
    if (op !== "release_agent" || typeof agentId !== "string" || !agentId.trim()
      || Buffer.byteLength(agentId, "utf8") > 4096 || /[\x00-\x1f\x7f-\x9f]/.test(agentId)) {
      return Promise.reject(new ProcessingAdapterError("invalid_request", "invalid_request"));
    }
    const frame = Buffer.from(
      `${JSON.stringify({
        protocol: PROCESSING_CONTROL_PROTOCOL,
        requestId: "ctrl",
        generation: this.generation,
        op,
        agentId,
      })}\n`,
      "utf8",
    );
    if (frame.length > PROCESSING_MAX_FRAME_BYTES) {
      return Promise.reject(new ProcessingAdapterError("invalid_request", "invalid_request"));
    }
    if (this.queue.length + Number(!!this.active) >= MAX_QUEUE) {
      return Promise.reject(new ProcessingAdapterError("backpressure", "backpressure"));
    }
    return new Promise((resolve, reject) => {
      const call: Call = {
        control: { op, agentId },
        frame,
        resolve,
        reject,
        signal: options.signal,
      };
      call.abort = () => {
        if (this.active === call) this.fence("unavailable", "writer_unavailable");
        else {
          const index = this.queue.indexOf(call);
          if (index >= 0) {
            this.queue.splice(index, 1); this.cleanup(call);
            call.reject(new ProcessingAdapterError("unavailable", "writer_unavailable"));
          }
        }
      };
      call.signal?.addEventListener("abort", call.abort, { once: true });
      this.queue.push(call);
      this.dispatch();
    });
  }

  close(mode: WorkerCloseMode = "cancel"): Promise<void> {
    if (this.finalization) return this.finalization;
    if (mode === "cancel") {
      this.fence("unavailable", "writer_unavailable");
      return this.closed;
    }
    // The owner drains admitted calls first. An incomplete drain takes the cancel path.
    if (!this.alive || this.active || this.queue.length) {
      this.fence("unavailable", "writer_unavailable");
      return this.closed.then(() => { throw new ProcessingAdapterError("unavailable", "writer_unavailable"); });
    }
    const deadline = setTimeout(() => this.fence("unavailable", "timeout"), FINALIZER_TIMEOUT_MS);
    this.finalization = this.closed.then(async () => {
      clearTimeout(deadline);
      // A successful leader and closed pipes do not prove its process group exited.
      const pid = this.child.pid;
      if (pid && signalWorkerGroup(pid, "SIGKILL")) {
        const until = performance.now() + 1_000;
        while (signalWorkerGroup(pid, 0)) {
          if (performance.now() >= until) throw new ProcessingAdapterError("unavailable", "timeout");
          await new Promise(resolve => setTimeout(resolve, 10));
        }
        throw new ProcessingAdapterError("unavailable", "child_exit");
      }
      if (this.fenced || this.child.exitCode !== 0) throw new ProcessingAdapterError("unavailable", "child_exit");
    });
    this.child.stdin.end();
    return this.finalization;
  }

  private cleanup(call: Call): void {
    clearTimeout(call.timer);
    if (call.abort) call.signal?.removeEventListener("abort", call.abort);
  }

  private fence(code: FailureCode, reason?: ProcessingFailureReason): void {
    if (this.fenced) return;
    this.fenced = true;
    const classified: ProcessingFailureReason = reason ?? (code === "unavailable" ? "writer_unavailable" : code);
    const calls = [...(this.active ? [this.active] : []), ...this.queue.splice(0)];
    this.active = undefined;
    this.frame = undefined; this.frameBytes = 0;
    for (const call of calls) {
      this.cleanup(call);
      if (this.joined) call.reject(new ProcessingAdapterError(code, classified));
      else this.failures.push({ call, code, reason: classified });
    }
    // SIGKILL bounds shutdown even for callbacks that ignore termination or hold stdin.
    if (this.child.pid) {
      try { process.kill(-this.child.pid, "SIGKILL"); }
      catch { this.child.kill("SIGKILL"); }
    } else this.child.kill("SIGKILL");
    this.child.stdin.destroy();
  }

  private dispatch(): void {
    if (this.fenced || this.active) return;
    const call = this.queue.shift();
    if (!call) return;
    this.active = call;
    if (this.attemptCounter >= Number.MAX_SAFE_INTEGER) { this.fence("unavailable", "writer_unavailable"); return; }
    try {
      const wireRequestId = `nexus_${this.attemptNonce}_${++this.attemptCounter}`;
      call.wireRequestId = wireRequestId;
      if (call.control) {
        call.frame = Buffer.from(
          `${JSON.stringify({
            protocol: PROCESSING_CONTROL_PROTOCOL,
            requestId: wireRequestId,
            generation: this.generation,
            op: call.control.op,
            agentId: call.control.agentId,
          })}\n`,
          "utf8",
        );
      } else if (call.batchRequests) {
        const wireEvents = call.batchRequests.map((req, index) => {
          const cloned = structuredClone(req);
          cloned.requestId = `${wireRequestId}_${index}`;
          return parseProcessingRequest(cloned);
        });
        call.frame = Buffer.from(
          `${JSON.stringify({
            protocol: PROCESSING_BATCH_PROTOCOL,
            requestId: wireRequestId,
            generation: this.generation,
            events: wireEvents,
            ...(call.batchCheckpoint !== undefined ? { checkpoint: call.batchCheckpoint } : {}),
          })}\n`,
          "utf8",
        );
      } else {
        const wireRequest = structuredClone(call.request!);
        wireRequest.requestId = wireRequestId;
        call.wireRequest = parseProcessingRequest(wireRequest);
        call.frame = Buffer.from(`${JSON.stringify(call.wireRequest)}\n`, "utf8");
      }
      if (call.frame.length > PROCESSING_MAX_FRAME_BYTES) throw new ProcessingAdapterError("invalid_request", "invalid_request");
    } catch (error) {
      const code = error instanceof ProcessingAdapterError ? error.code : "invalid_request";
      const reason = error instanceof ProcessingAdapterError ? error.reason : "invalid_request";
      this.fence(code, reason); return;
    }
    call.timer = setTimeout(() => this.fence(this.frameBytes ? "invalid_result" : "unavailable", "timeout"), this.timeoutMs);
    // A single admitted write is bounded by 8 MiB. Its callback gates publication
    // and the next write, so Writable's internal backpressure queue cannot grow.
    call.written = new Promise(resolve => {
      this.child.stdin.write(call.frame, error => {
        if (error) this.fence("unavailable", "child_exit");
        resolve();
      });
    });
  }

  private read(chunk: Buffer): void {
    if (this.fenced) return;
    const call = this.active;
    if (!call || call.validating) { this.fence("invalid_result", "invalid_result"); return; }
    const newline = chunk.indexOf(10);
    const offset = this.frameBytes;
    this.frameBytes += chunk.length;
    if (this.frameBytes > PROCESSING_MAX_FRAME_BYTES || (newline >= 0 && newline !== chunk.length - 1)) {
      this.fence("invalid_result", "invalid_result"); return;
    }
    this.frame ??= Buffer.allocUnsafe(PROCESSING_MAX_FRAME_BYTES);
    chunk.copy(this.frame, offset);
    if (newline < 0) return;
    call.validating = true;
    let response: unknown;
    try {
      const frame = this.frame.subarray(0, this.frameBytes);
      this.frame = undefined; this.frameBytes = 0;
      response = strictJson(new TextDecoder("utf-8", { fatal: true }).decode(frame));
    } catch { this.fence("invalid_result", "invalid_result"); return; }
    void this.validate(call, response);
  }

  private async validate(call: Call, response: unknown): Promise<void> {
    try {
      if (call.control) {
        const wireRequestId = call.wireRequestId;
        if (!wireRequestId || !response || typeof response !== "object" || Array.isArray(response)) {
          throw new ProcessingAdapterError("invalid_result", "invalid_result");
        }
        const value = response as Record<string, unknown>;
        if (Object.hasOwn(value, "error")) {
          if (Object.keys(value).sort().join(",") !== "error,generation,protocol,requestId"
            || value.protocol !== PROCESSING_CONTROL_PROTOCOL) {
            throw new ProcessingAdapterError("invalid_result", "invalid_result");
          }
          if (value.requestId !== wireRequestId || value.generation !== this.generation) {
            throw new ProcessingAdapterError("identity_mismatch", "identity_mismatch");
          }
          const error = value.error;
          if (!error || typeof error !== "object" || Array.isArray(error)
            || Object.keys(error).join(",") !== "code"
            || !FAILURE_CODES.has((error as { code: FailureCode }).code)) {
            throw new ProcessingAdapterError("invalid_result", "invalid_result");
          }
          const code = (error as { code: FailureCode }).code;
          throw new ProcessingAdapterError(code, code === "unavailable" ? "writer_unavailable" : code);
        }
        if (Object.keys(value).sort().join(",") !== "generation,protocol,requestId,result"
          || value.protocol !== PROCESSING_CONTROL_PROTOCOL) {
          throw new ProcessingAdapterError("invalid_result", "invalid_result");
        }
        if (value.requestId !== wireRequestId || value.generation !== this.generation) {
          throw new ProcessingAdapterError("identity_mismatch", "identity_mismatch");
        }
        const res = value.result;
        if (!res || typeof res !== "object" || Array.isArray(res)
          || Object.keys(res).sort().join(",") !== "action,released"
          || (res as Record<string, unknown>).action !== "continue"
          || typeof (res as Record<string, unknown>).released !== "boolean") {
          throw new ProcessingAdapterError("invalid_result", "invalid_result");
        }
        await call.written;
        await new Promise<void>(resolve => setImmediate(resolve));
        if (this.fenced || this.active !== call) return;
        this.cleanup(call); this.active = undefined;
        call.resolve(structuredClone(response));
        this.dispatch();
        return;
      }
      if (call.batchRequests) {
        const wireRequestId = call.wireRequestId;
        if (!wireRequestId || !response || typeof response !== "object" || Array.isArray(response)) {
          throw new ProcessingAdapterError("invalid_result", "invalid_result");
        }
        const value = response as Record<string, unknown>;
        if (Object.hasOwn(value, "error")) {
          if (Object.keys(value).sort().join(",") !== "error,generation,protocol,requestId"
            || value.protocol !== PROCESSING_BATCH_PROTOCOL) {
            throw new ProcessingAdapterError("invalid_result", "invalid_result");
          }
          if (value.requestId !== wireRequestId || value.generation !== this.generation) {
            throw new ProcessingAdapterError("identity_mismatch", "identity_mismatch");
          }
          const error = value.error;
          if (!error || typeof error !== "object" || Array.isArray(error)
            || Object.keys(error).join(",") !== "code"
            || !FAILURE_CODES.has((error as { code: FailureCode }).code)) {
            throw new ProcessingAdapterError("invalid_result", "invalid_result");
          }
          const code = (error as { code: FailureCode }).code;
          throw new ProcessingAdapterError(code, code === "unavailable" ? "writer_unavailable" : code);
        }
        if (Object.keys(value).sort().join(",") !== "generation,protocol,requestId,result"
          || value.protocol !== PROCESSING_BATCH_PROTOCOL) {
          throw new ProcessingAdapterError("invalid_result", "invalid_result");
        }
        if (value.requestId !== wireRequestId || value.generation !== this.generation) {
          throw new ProcessingAdapterError("identity_mismatch", "identity_mismatch");
        }
        const res = value.result;
        if (!res || typeof res !== "object" || Array.isArray(res)
          || Object.keys(res).sort().join(",") !== "action,count"
          || (res as Record<string, unknown>).action !== "continue"
          || (res as Record<string, unknown>).count !== call.batchRequests.length) {
          throw new ProcessingAdapterError("invalid_result", "invalid_result");
        }
        await call.written;
        await new Promise<void>(resolve => setImmediate(resolve));
        if (this.fenced || this.active !== call) return;
        this.cleanup(call); this.active = undefined;
        call.resolve(structuredClone(response));
        this.dispatch();
        return;
      }
      const wireRequest = call.wireRequest;
      if (!wireRequest || !call.request) throw new ProcessingAdapterError("invalid_result", "invalid_result");
      if (response && typeof response === "object" && !Array.isArray(response) && Object.hasOwn(response, "error")) {
        const value = response as Record<string, unknown>;
        if (Object.keys(value).sort().join(",") !== "error,generation,invocationId,protocol,requestId"
          || value.protocol !== wireRequest.protocol) throw new ProcessingAdapterError("invalid_result", "invalid_result");
        for (const field of ["requestId", "invocationId", "generation"] as const) {
          if (value[field] !== wireRequest[field]) throw new ProcessingAdapterError("identity_mismatch", "identity_mismatch");
        }
        const error = value.error;
        if (!error || typeof error !== "object" || Array.isArray(error)
          || Object.keys(error).join(",") !== "code"
          || !FAILURE_CODES.has((error as { code: FailureCode }).code)) throw new ProcessingAdapterError("invalid_result", "invalid_result");
        const code = (error as { code: FailureCode }).code;
        throw new ProcessingAdapterError(code, code === "unavailable" ? "writer_unavailable" : code);
      }
      // P1 is the final authority for result schema, source facts and rejection.
      await prepareProcessing(wireRequest, async () => response);
      const outward = structuredClone(response) as Record<string, unknown>;
      outward.requestId = call.request.requestId;
      await prepareProcessing(call.request, async () => outward);
      await call.written;
      // Let already readable duplicate/unsolicited frames fence before publication.
      await new Promise<void>(resolve => setImmediate(resolve));
      if (this.fenced || this.active !== call) return;
      this.cleanup(call); this.active = undefined;
      call.resolve(outward);
      this.dispatch();
    } catch (error) {
      const code = error instanceof ProcessingAdapterError ? error.code : "invalid_result";
      const reason = error instanceof ProcessingAdapterError ? error.reason : "invalid_result";
      this.fence(code, reason);
    }
  }
}

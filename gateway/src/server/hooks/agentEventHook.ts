import { createHash } from "node:crypto";
import { isAbsolute } from "node:path";
import type { ProcessingRequest } from "@shared/types";
import { PersistentProcessRunner, type PersistentProcessRunnerOptions, type WorkerCloseMode } from "./persistentProcessRunner";
import { parseProcessingRequest, prepareProcessing, ProcessingAdapterError } from "./processingAdapter";

/** Live, observational invocation. It proves neither a Core write nor a native commit. */
export interface AgentHookEvent {
  protocol: "nexus.agent-hook/v1";
  invocationId: string;
  binding: ProcessingRequest["binding"];
  document: ProcessingRequest["document"];
}
type Runner = Pick<PersistentProcessRunner, "invoke" | "close" | "closed"> & {
  readonly alive?: boolean;
  invokeBatch?: PersistentProcessRunner["invokeBatch"];
  invokeControl?: PersistentProcessRunner["invokeControl"];
};
export type AgentHookHealth = { state: "waiting" | "active" | "terminal" | "stopped"; error: string | null };

export function agentHookRequest(raw: unknown, generation: string): ProcessingRequest {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)
    || Object.keys(raw).sort().join(",") !== "binding,document,invocationId,protocol"
    || (raw as AgentHookEvent).protocol !== "nexus.agent-hook/v1") throw new ProcessingAdapterError("invalid_request");
  const event = raw as AgentHookEvent;
  return parseProcessingRequest({ protocol: "nexus.processing/v1", requestId: event.invocationId,
    invocationId: event.invocationId, generation, event: "agent.output", binding: event.binding, document: event.document });
}

/** Direct process call only. No durable queue, event replay, retry or Core disposition. */
export class AgentEventHook {
  private runner?: Runner;
  private stopped = false;
  private closing?: Promise<void>;
  private operations = new Set<Promise<void>>();
  private bytes = 0;
  private state: AgentHookHealth = { state: "waiting", error: null };
  constructor(private readonly options: PersistentProcessRunnerOptions,
    private readonly create: (options: PersistentProcessRunnerOptions) => Runner = options => new PersistentProcessRunner(options)) {}

  health(): AgentHookHealth { return { ...this.state }; }

  handle(raw: unknown, options: { checkpoint?: string } = {}): Promise<void> {
    if (options.checkpoint !== undefined) {
      return this.handleBatch([raw], { checkpoint: options.checkpoint });
    }
    if (this.stopped) return Promise.reject(new ProcessingAdapterError("unavailable", "writer_unavailable"));
    let request: ProcessingRequest;
    try { request = agentHookRequest(raw, this.options.generation); }
    catch (error) { return Promise.reject(error); }
    const bytes = Buffer.byteLength(JSON.stringify(request));
    if (this.operations.size >= 16 || this.bytes + bytes > 16 * 1024 * 1024)
      return Promise.reject(new ProcessingAdapterError("backpressure", "backpressure"));
    this.bytes += bytes;
    // Defer work until it is owned in operations; close always joins it.
    const operation = Promise.resolve().then(async () => {
      if (this.stopped) throw new ProcessingAdapterError("unavailable", "writer_unavailable");
      if (this.runner && this.runner.alive === false) {
        const retired = this.runner;
        await retired.closed;
        if (this.runner === retired) this.runner = undefined;
      }
      if (this.stopped) throw new ProcessingAdapterError("unavailable", "writer_unavailable");
      if (!this.runner) {
        const runner = this.create(this.options); this.runner = runner;
        void runner.closed.then(() => { if (this.runner === runner) this.runner = undefined; });
      }
      const runner = this.runner;
      let response: unknown;
      try {
        response = await runner.invoke(request);
      } catch (error) {
        if (runner.alive === false) {
          await runner.closed;
          if (this.runner === runner) this.runner = undefined;
        }
        throw error;
      }
      await prepareProcessing(request, async () => response);
      const result = (response as { result?: { action?: unknown } }).result;
      if (result?.action !== "continue") throw new ProcessingAdapterError("invalid_result", "invalid_result");
      if (!this.stopped) this.state = { state: "active", error: null };
    }).catch(error => {
      const safe = error instanceof ProcessingAdapterError ? error : new ProcessingAdapterError("unavailable", "writer_unavailable");
      if (!this.stopped) this.state = { state: "terminal", error: safe.code };
      throw safe;
    });
    this.operations.add(operation);
    void operation.finally(() => { this.operations.delete(operation); this.bytes -= bytes; }).catch(() => undefined);
    return operation;
  }

  handleBatch(raws: readonly unknown[], options: { checkpoint?: string } = {}): Promise<void> {
    if (this.stopped) return Promise.reject(new ProcessingAdapterError("unavailable", "writer_unavailable"));
    if (!Array.isArray(raws) || raws.length === 0) {
      return Promise.reject(new ProcessingAdapterError("invalid_request", "invalid_request"));
    }
    const requests: ProcessingRequest[] = [];
    let bytes = 0;
    try {
      let laneAgent: string | undefined;
      let laneSession: string | undefined;
      for (const raw of raws) {
        const request = agentHookRequest(raw, this.options.generation);
        if (laneAgent === undefined) {
          laneAgent = request.binding.agentId;
          laneSession = request.binding.sessionId;
        } else if (request.binding.agentId !== laneAgent || request.binding.sessionId !== laneSession) {
          throw new ProcessingAdapterError("invalid_request", "invalid_request");
        }
        requests.push(request);
        bytes += Buffer.byteLength(JSON.stringify(request));
      }
    } catch (error) {
      return Promise.reject(error);
    }
    if (this.operations.size >= 16 || this.bytes + bytes > 16 * 1024 * 1024) {
      return Promise.reject(new ProcessingAdapterError("backpressure", "backpressure"));
    }
    this.bytes += bytes;
    const operation = Promise.resolve().then(async () => {
      if (this.stopped) throw new ProcessingAdapterError("unavailable", "writer_unavailable");
      if (this.runner && this.runner.alive === false) {
        const retired = this.runner;
        await retired.closed;
        if (this.runner === retired) this.runner = undefined;
      }
      if (this.stopped) throw new ProcessingAdapterError("unavailable", "writer_unavailable");
      if (!this.runner) {
        const runner = this.create(this.options); this.runner = runner;
        void runner.closed.then(() => { if (this.runner === runner) this.runner = undefined; });
      }
      const runner = this.runner;
      let response: unknown;
      try {
        if (typeof runner.invokeBatch === "function") {
          response = await runner.invokeBatch(
            requests,
            options.checkpoint !== undefined ? { checkpoint: options.checkpoint } : {},
          );
        } else if (requests.length === 1) {
          response = await runner.invoke(requests[0]!);
          await prepareProcessing(requests[0]!, async () => response);
          const single = (response as { result?: { action?: unknown } }).result;
          if (single?.action !== "continue") throw new ProcessingAdapterError("invalid_result", "invalid_result");
          if (!this.stopped) this.state = { state: "active", error: null };
          return;
        } else {
          throw new ProcessingAdapterError("unavailable", "writer_unavailable");
        }
      } catch (error) {
        if (runner.alive === false) {
          await runner.closed;
          if (this.runner === runner) this.runner = undefined;
        }
        throw error;
      }
      const result = (response as { result?: { action?: unknown; count?: unknown } }).result;
      if (result?.action !== "continue" || result?.count !== requests.length) {
        throw new ProcessingAdapterError("invalid_result", "invalid_result");
      }
      if (!this.stopped) this.state = { state: "active", error: null };
    }).catch(error => {
      const safe = error instanceof ProcessingAdapterError ? error : new ProcessingAdapterError("unavailable", "writer_unavailable");
      if (!this.stopped) this.state = { state: "terminal", error: safe.code };
      throw safe;
    });
    this.operations.add(operation);
    void operation.finally(() => { this.operations.delete(operation); this.bytes -= bytes; }).catch(() => undefined);
    return operation;
  }

  releaseAgent(agentId: string): Promise<boolean> {
    if (this.stopped || !this.runner || this.runner.alive === false || typeof this.runner.invokeControl !== "function") {
      return Promise.resolve(false);
    }
    const runner = this.runner;
    const operation = Promise.resolve().then(async () => {
      if (this.stopped || runner.alive === false) return false;
      const response = await runner.invokeControl!("release_agent", agentId);
      const result = (response as { result?: { action?: unknown; released?: unknown } }).result;
      return result?.action === "continue" && result?.released === true;
    }).catch(() => false);
    const tracked = operation.then(() => undefined);
    this.operations.add(tracked);
    void tracked.finally(() => this.operations.delete(tracked)).catch(() => undefined);
    return operation;
  }

  close(mode: WorkerCloseMode = "cancel"): Promise<void> {
    if (this.closing) return this.closing;
    this.stopped = true; this.state = { state: "stopped", error: null };
    return this.closing = (async () => {
      try { await this.runner?.close(mode); }
      finally { await Promise.allSettled([...this.operations]); }
    })();
  }
}

/** Operator-selected Python script, never a shell command or inherited credentials. */
export function agentHookConfig(env: NodeJS.ProcessEnv = process.env): PersistentProcessRunnerOptions | null {
  const raw = env.NEXUS_AGENT_OUTPUT_HOOK;
  if (raw === undefined) return null;
  let config: Record<string, unknown>;
  try { config = JSON.parse(raw); } catch { throw new ProcessingAdapterError("invalid_request"); }
  if (!config || typeof config !== "object" || Array.isArray(config)
    || Object.keys(config).sort().join(",") !== "python,script"
    || ![config.python, config.script].every(path => typeof path === "string" && isAbsolute(path)
      && !path.includes("\0") && Buffer.byteLength(path) <= 4096)) throw new ProcessingAdapterError("invalid_request");
  const generation = createHash("sha256").update(JSON.stringify([config.python, config.script])).digest("hex");
  return { command: [config.python as string, "-I", "-m", "egregore_nexus.hooks.runner", "--script",
    config.script as string, "--generation", generation], generation };
}

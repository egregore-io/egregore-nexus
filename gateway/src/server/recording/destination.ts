import { ProcessingAdapterError, validatePreparedProcessing, validateProcessingFinish } from "../hooks/processingAdapter";
import type { ProcessingDestination, ProcessingHandoff, ProcessingOptionalExecutor } from "../hooks/processingTypes";
import { gatewayPushEvents } from "../agui/pushEventsBus.mjs";
import { acquireRecordingRoot, RecordingError, type RecordingConfig } from "./config";
import type { RecordingRootOwner } from "./ownership";
import { RecorderProcess, type WorkerOptions } from "./worker";

export interface RecordingDestinationOptions {
  maxChildren?: number;
  worker?: Omit<WorkerOptions, "module">;
  onCommitted?: (event: { agentId: string; sessionId: string; seq?: number }) => void;
}

// These codes, not exception text or broad native_* prefixes, permit retry. Every
// failed operation joins its writer before the generic owner can retry a handoff.
const unavailable = new Set([
  "native_resource_unavailable", "native_rejected_io", "native_outcome_unknown", "storage_failure", "recording_locked",
  "recording_worker_closed", "recording_worker_unavailable", "recording_worker_timeout", "recording_root_owner_lost",
]);
const identityErrors = new Set(["binding_mismatch", "native_binding_mismatch", "recording_root_identity_mismatch"]);
const integrityErrors = new Set([
  "integrity_failure", "idempotency_conflict", "native_idempotency_conflict", "native_corrupt_state",
  "native_corrupt", "receipt_mismatch", "predecessor_mismatch", "pending_conflict",
]);
function failure(error: unknown): ProcessingAdapterError {
  if (error instanceof ProcessingAdapterError) return error;
  if (error instanceof RecordingError) {
    if (unavailable.has(error.code)) return new ProcessingAdapterError("unavailable");
    if (error.code === "recording_worker_busy") return new ProcessingAdapterError("backpressure");
    if (identityErrors.has(error.code)) return new ProcessingAdapterError("identity_mismatch");
    if (integrityErrors.has(error.code)) return new ProcessingAdapterError("integrity_failure");
    if (["invalid_request", "recording_frame_too_large", "frame_too_large"].includes(error.code)) return new ProcessingAdapterError("invalid_request");
  }
  // Unknown faults, authorization, invalid schemas and installation failures do
  // not turn into an endless availability retry (nor disclose child diagnostics).
  return new ProcessingAdapterError("invalid_result");
}
function fields(value: unknown, keys: string[], code: "invalid_request" | "invalid_result" = "invalid_request"): asserts value is Record<string, unknown> {
  if (!value || typeof value !== "object" || Array.isArray(value)
    || ![Object.prototype, null].includes(Object.getPrototypeOf(value))
    || Object.keys(value).length !== keys.length || keys.some(key => !Object.hasOwn(value, key))) throw new ProcessingAdapterError(code);
}
function token(value: unknown) {
  if (typeof value !== "string" || !value.trim() || Buffer.byteLength(value) > 4096 || /[\x00-\x1f\x7f-\x9f]/.test(value)) {
    throw new ProcessingAdapterError("invalid_request");
  }
  // Code-point iteration preserves valid pairs while rejecting lone UTF-16
  // surrogates before configuration can acquire a filesystem/native target.
  for (const point of value) {
    const code = point.codePointAt(0)!;
    if (code >= 0xd800 && code <= 0xdfff) throw new ProcessingAdapterError("invalid_request");
  }
}
function validateDestination(destination: ProcessingDestination) {
  fields(destination, ["identity", "generation"]); token(destination.identity); token(destination.generation);
}
function validateHandoff(payload: ProcessingHandoff, destination: ProcessingDestination): ProcessingHandoff {
  fields(payload, ["protocol", "handoffId", "invocationId", "generation", "event", "binding", "preparedDigest", "prepared", "core", "destination"]);
  if (payload.protocol !== "nexus.processing.handoff/v1") throw new ProcessingAdapterError("invalid_request");
  token(payload.handoffId); validateDestination(payload.destination);
  if (payload.destination.identity !== destination.identity || payload.destination.generation !== destination.generation) throw new ProcessingAdapterError("identity_mismatch");
  const prepared = validatePreparedProcessing(payload.prepared);
  if (payload.event !== prepared.event) throw new ProcessingAdapterError("identity_mismatch");
  validateProcessingFinish(prepared, { protocol: prepared.protocol, requestId: payload.handoffId,
    invocationId: payload.invocationId, generation: payload.generation, preparedDigest: payload.preparedDigest,
    binding: payload.binding, core: payload.core });
  // Own the admitted snapshot across awaits; caller mutation cannot retarget it.
  return structuredClone(payload);
}

interface Lane { key: string; worker: RecorderProcess; busy: boolean }

/** Direct integration only. No roster, SDK Client, credentials or stream cursor. */
export async function createRecordingDestination(config: RecordingConfig, destination: ProcessingDestination,
  options: RecordingDestinationOptions = {}): Promise<ProcessingOptionalExecutor> {
  validateDestination(destination);
  const maximum = options.maxChildren ?? 8;
  if (!Number.isSafeInteger(maximum) || maximum < 1 || maximum > 8) throw new ProcessingAdapterError("invalid_request");
  const gateway = config.gatewayUrl;
  token(gateway);
  if (!gateway || gateway.length > 4096 || /[\x00-\x20\x7f\\?#]/.test(gateway) || gateway.endsWith("/")) throw new ProcessingAdapterError("invalid_request");
  let url: URL;
  try { url = new URL(gateway); } catch { throw new ProcessingAdapterError("invalid_request"); }
  const authority = gateway.match(/^https?:\/\/([^/]+)/i)?.[1];
  if (!["http:", "https:"].includes(url.protocol) || !url.hostname || url.username || url.password
    || !authority || authority.includes("@")) throw new ProcessingAdapterError("invalid_request");
  const ownedConfig: RecordingConfig = { python: config.python, ...(config.binary ? { binary: config.binary } : {}), root: config.root, gatewayUrl: gateway };
  const ownedDestination = Object.freeze({ ...destination });
  const workerOptions: WorkerOptions = { ...options.worker, module: "pipeline_service" };
  const root: RecordingRootOwner = await acquireRecordingRoot(ownedConfig.root, gateway, ownedConfig.python, undefined, ownedConfig.binary);
  const lanes = new Map<string, Lane>();
  const activeTargets = new Set<string>();
  const operations = new Set<Promise<void>>();
  let stopped = false; let closing: Promise<void> | undefined;

  function close(): Promise<void> {
    if (closing) return closing;
    stopped = true;
    // A blocked native call cannot receive a graceful close request. Terminate
    // immediately, join actual OS close, then surrender the lifetime root fence.
    const joining = Promise.all([...lanes.values()].map(lane => lane.worker.terminate()));
    return closing = (async () => {
      await joining;
      await Promise.allSettled([...operations]);
      await Promise.all([...lanes.values()].map(lane => lane.worker.terminate()));
      lanes.clear(); await root();
    })();
  }
  void root.lost.then(() => close()).catch(() => undefined);
  function assertAdmitted(signal: AbortSignal) {
    if (stopped || signal.aborted) throw new ProcessingAdapterError("unavailable");
    try { root.assertHeld(); }
    catch { void close().catch(() => undefined); throw new ProcessingAdapterError("unavailable"); }
  }
  async function retire(lane: Lane, terminate: boolean) {
    if (terminate) await lane.worker.terminate(); else await lane.worker.close();
    if (lanes.get(lane.key) === lane) lanes.delete(lane.key);
  }
  async function run(payload: ProcessingHandoff, key: string, signal: AbortSignal) {
    let lane: Lane | undefined;
    const cancel = () => { if (lane) void lane.worker.terminate(); };
    signal.addEventListener("abort", cancel, { once: true });
    try {
      assertAdmitted(signal);
      lane = lanes.get(key);
      if (lane?.worker.exited) { await retire(lane, true); lane = undefined; }
      if (!lane && lanes.size >= maximum) {
        const idle = [...lanes.values()].find(candidate => !candidate.busy);
        if (!idle) throw new ProcessingAdapterError("backpressure");
        idle.busy = true; lane = idle;
        await retire(idle, false); lane = undefined;
      }
      assertAdmitted(signal);
      if (!lane) {
        if (lanes.size >= maximum) throw new ProcessingAdapterError("backpressure");
        lane = { key, worker: new RecorderProcess(ownedConfig, false, workerOptions), busy: true };
        lanes.set(key, lane);
        const binding = { gateway, agentId: payload.binding.agentId, sessionId: payload.binding.sessionId };
        const result = await lane.worker.request("open", { binding, destination: ownedDestination });
        fields(result, ["binding", "destination"], "invalid_result");
        fields(result.binding, ["gateway", "agentId", "sessionId"], "invalid_result");
        fields(result.destination, ["identity", "generation"], "invalid_result");
        if (result.binding.gateway !== gateway || result.binding.agentId !== binding.agentId || result.binding.sessionId !== binding.sessionId
          || result.destination.identity !== ownedDestination.identity || result.destination.generation !== ownedDestination.generation) throw new ProcessingAdapterError("identity_mismatch");
      }
      lane.busy = true; assertAdmitted(signal);
      const result = await lane.worker.request("process", { handoff: payload });
      assertAdmitted(signal);
      // Native receipt verification and full-width revision integers stay in
      // Python. This boundary accepts only the minimal exact acknowledgement.
      fields(result, ["handoffId", "committed"], "invalid_result");
      if (result.handoffId !== payload.handoffId || result.committed !== true) throw new ProcessingAdapterError("invalid_result");
      const receipt = payload.core?.receipt as Record<string, unknown> | undefined;
      const rawSeq = receipt?.seq;
      const seq = typeof rawSeq === "number" && Number.isSafeInteger(rawSeq) && rawSeq > 0 ? rawSeq : undefined;
      (options.onCommitted ?? ((committed) => gatewayPushEvents.publishTranscriptUpdated(committed)))({
        agentId: payload.binding.agentId,
        sessionId: payload.binding.sessionId,
        ...(seq !== undefined ? { seq } : {}),
      });
    } catch (error) {
      if (lane) await retire(lane, true);
      throw failure(error);
    } finally {
      signal.removeEventListener("abort", cancel);
      if (lane) lane.busy = false;
    }
  }
  return {
    destination: ownedDestination,
    execute(raw, { signal }) {
      let payload: ProcessingHandoff;
      try { assertAdmitted(signal); payload = validateHandoff(raw, ownedDestination); }
      catch (error) { return Promise.reject(failure(error)); }
      // runtimeId is provenance, not a second writer for the same native target.
      const key = JSON.stringify([payload.binding.agentId, payload.binding.sessionId]);
      if (activeTargets.has(key) || lanes.get(key)?.busy) return Promise.reject(new ProcessingAdapterError("backpressure"));
      activeTargets.add(key);
      const operation = run(payload, key, signal).finally(() => { activeTargets.delete(key); operations.delete(operation); });
      operations.add(operation); return operation;
    },
    close,
  };
}

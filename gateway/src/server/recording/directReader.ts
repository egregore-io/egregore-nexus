import { constants } from "node:fs";
import { access, lstat, realpath } from "node:fs/promises";
import { dirname, isAbsolute, join, resolve } from "node:path";
import type { ProcessingDestination } from "../hooks/processingTypes";
import { isWin32PathVerifiedForConfig, RecordingError, type RecordingConfig } from "./config";
import {
  formatWin32VerdictDetail,
  logWin32Refusal,
  verifyWin32TargetsSecurity,
  type Win32PathTarget,
} from "./windowsPrivateFiles";
import {
  attachStepNumbersToHistoryPage,
  pruneSupersededUserInputs,
  trailingEntryNeedsSuccessorPeek,
  type HistoryPageLike,
} from "./activeBranch";
import type { HistoryQuery, RecordingBinding, RecordingReader } from "./registry";
import { RecorderProcess, type WorkerOptions } from "./worker";

export interface DirectRecordingHealth {
  binding: RecordingBinding;
  state: "configured" | "waiting" | "active" | "retryable" | "terminal" | "stopped" | "unavailable";
  error: string | null;
}
export type RecordingServiceHealth = (binding: RecordingBinding, signal?: AbortSignal) => Promise<DirectRecordingHealth> | DirectRecordingHealth;
export interface DirectRecordingReaderOptions { maxReaders?: number; worker?: Omit<WorkerOptions, "module">; mode?: "direct" | "hook" }
export interface DirectRecordingReader extends RecordingReader {
  status(binding: RecordingBinding, signal?: AbortSignal): Promise<unknown>;
  close(): Promise<void>;
}

function require(value: unknown, code: string, status = 503): asserts value {
  if (!value) throw new RecordingError(code, status);
}
function object(value: unknown, keys: string[], code: string, optional: string[] = []): asserts value is Record<string, unknown> {
  require(value && typeof value === "object" && !Array.isArray(value)
    && [Object.prototype, null].includes(Object.getPrototypeOf(value)), code);
  require(keys.every(key => Object.hasOwn(value, key))
    && Object.keys(value).every(key => keys.includes(key) || optional.includes(key)), code);
}
function scalar(value: unknown): value is string {
  if (typeof value !== "string") return false;
  for (const point of value) {
    const n = point.codePointAt(0)!;
    if (n >= 0xd800 && n <= 0xdfff) return false;
  }
  return true;
}
function token(value: unknown): value is string {
  return scalar(value) && !!value.trim() && Buffer.byteLength(value) <= 4096 && !/[\x00-\x1f\x7f-\x9f]/.test(value);
}
function absolute(value: unknown): value is string {
  return token(value) && isAbsolute(value) && resolve(value) === value;
}
function gatewayUrl(value: unknown): value is string {
  if (!token(value) || /[\x00-\x20\x7f\\?#]/.test(value) || value.endsWith("/")) return false;
  try {
    const url = new URL(value); const authority = value.match(/^https?:\/\/([^/]+)/i)?.[1];
    return !!authority && !authority.includes("@") && ["http:", "https:"].includes(url.protocol)
      && !!url.hostname && !url.username && !url.password;
  } catch { return false; }
}
function checkedBinding(value: unknown, gateway: string, code = "recording_binding_invalid"): RecordingBinding {
  object(value, ["gateway", "agentId", "sessionId"], code);
  require(value.gateway === gateway && token(value.agentId) && token(value.sessionId), code, 400);
  return { gateway, agentId: value.agentId, sessionId: value.sessionId };
}
function cursor(value: unknown): boolean {
  return value === null || scalar(value) && value.length > 0 && value.length <= 4096;
}
function checkedQuery(value: unknown): HistoryQuery {
  const code = "recording_query_invalid";
  object(value, ["cursor", "direction", "limit"], code);
  require(cursor(value.cursor) && ["before", "after"].includes(value.direction as string)
    && Number.isSafeInteger(value.limit) && Number(value.limit) >= 1 && Number(value.limit) <= 200, code, 400);
  return { cursor: value.cursor as string | null, direction: value.direction as HistoryQuery["direction"], limit: value.limit as number };
}

/** Read-only counterpart of config qualification: never creates or acquires a root. */
async function checkedPathLstat(path: string, directory: boolean, privateLeaf: boolean): Promise<void> {
  const code = "recording_configuration_invalid";
  const posix = process.platform !== "win32";
  const uid = posix ? process.getuid?.() : undefined;
  for (let current = path; ; current = dirname(current)) {
    const info = await lstat(current);
    require(!info.isSymbolicLink() && (!posix || info.uid === 0 || info.uid === uid), code);
    if (current === path) {
      require((directory ? info.isDirectory() : info.isFile())
        && (!posix || (privateLeaf ? info.uid === uid && (info.mode & 0o077) === 0 : (info.mode & 0o022) === 0)), code);
    } else {
      require(info.isDirectory() && (!posix || (info.mode & 0o022) === 0 || (info.mode & 0o1000) !== 0), code);
    }
    if (dirname(current) === current) break;
  }
}

function checkedPage(raw: unknown, binding: RecordingBinding, query: HistoryQuery): unknown {
  const code = "recording_protocol_invalid";
  object(raw, ["version", "binding", "recordingId", "nativeVersion", "records", "before", "after", "has_before", "has_after"], code);
  const bound = checkedBinding(raw.binding, binding.gateway, code);
  require(raw.version === 1 && bound.agentId === binding.agentId && bound.sessionId === binding.sessionId
    && token(raw.recordingId) && Array.isArray(raw.records) && raw.records.length <= query.limit
    && cursor(raw.before) && cursor(raw.after) && typeof raw.has_before === "boolean" && typeof raw.has_after === "boolean", code);
  if (raw.nativeVersion === null) {
    require(raw.records.length === 0 && raw.before === null && raw.after === null && !raw.has_before && !raw.has_after, code);
  } else {
    object(raw.nativeVersion, ["fileIdentity", "branchId", "revision"], code);
    require(token(raw.nativeVersion.fileIdentity) && raw.nativeVersion.branchId === "main"
      && Number.isSafeInteger(raw.nativeVersion.revision) && Number(raw.nativeVersion.revision) >= 0, code);
    let previous: [number, number] | undefined;
    for (const entry of raw.records) {
      require(entry && typeof entry === "object" && !Array.isArray(entry) && entry.branch_id === "main"
        && Number.isSafeInteger(entry.revision) && entry.revision > 0 && entry.revision <= Number(raw.nativeVersion.revision)
        && Number.isSafeInteger(entry.ordinal) && entry.ordinal >= 0 && entry.ordinal < 16384
        && entry.record && typeof entry.record === "object" && !Array.isArray(entry.record), code);
      require(!previous || entry.revision > previous[0] || entry.revision === previous[0] && entry.ordinal > previous[1], code);
      previous = [entry.revision, entry.ordinal];
    }
  }
  return raw;
}

/** No registry/lifecycle attachment or native owner. The caller supplies actual lane health. */
export async function createDirectRecordingReader(config: RecordingConfig, destination: ProcessingDestination,
  serviceHealth: RecordingServiceHealth, options: DirectRecordingReaderOptions = {}): Promise<DirectRecordingReader> {
  require(typeof serviceHealth === "function", "recording_health_required");
  const configuration = "recording_configuration_invalid";
  object(config, ["python", "root", "gatewayUrl"], configuration, ["tokenFile", "binary"]);
  const hasBinary = typeof config.binary === "string" && config.binary.length > 0;
  require((hasBinary ? absolute(config.binary) : absolute(config.python)) && absolute(config.root) && gatewayUrl(config.gatewayUrl), configuration);
  // A legacy token-file option is inert: it grants no read authority and is never opened or forwarded.
  require(config.tokenFile === undefined || absolute(config.tokenFile), configuration);
  object(destination, ["identity", "generation"], "recording_destination_invalid");
  require(token(destination.identity) && token(destination.generation), "recording_destination_invalid");
  object(options, [], configuration, ["maxReaders", "worker", "mode"]);
  require(options.mode === undefined || options.mode === "direct" || options.mode === "hook", configuration);
  const mode = options.mode ?? "direct";
  require(!hasBinary || mode === "hook", configuration);
  const maximum = options.maxReaders === undefined ? 4 : options.maxReaders;
  require(typeof maximum === "number" && Number.isSafeInteger(maximum) && maximum >= 1 && maximum <= 4, configuration);
  if (options.worker !== undefined) {
    object(options.worker, [], configuration, ["spawn", "requestMs", "closeMs"]);
    require(options.worker.spawn === undefined || typeof options.worker.spawn === "function", configuration);
    for (const timeout of [options.worker.requestMs, options.worker.closeMs]) {
      require(timeout === undefined || typeof timeout === "number" && Number.isSafeInteger(timeout) && timeout > 0, configuration);
    }
  }
  const ownedGatewayUrl = config.gatewayUrl as string;
  const owned: RecordingConfig = {
    python: config.python,
    ...(hasBinary ? { binary: config.binary } : {}),
    root: config.root,
    gatewayUrl: ownedGatewayUrl,
  };
  const target = Object.freeze({ identity: destination.identity, generation: destination.generation });
  const workerOptions: WorkerOptions = { ...options.worker, module: mode === "hook" ? "hook_service" : "pipeline_service" };
  try {
    const win32Targets: Win32PathTarget[] = [];
    const checkTarget = async (targetPath: string, directory: boolean, privateLeaf: boolean) => {
      await checkedPathLstat(targetPath, directory, privateLeaf);
      if (process.platform === "win32") {
        if (!(await isWin32PathVerifiedForConfig(config, targetPath, directory, privateLeaf))) {
          win32Targets.push({ path: targetPath, isDir: directory, privateLeaf });
        }
      }
    };
    if (owned.binary) {
      await checkTarget(owned.binary, false, false);
      await access(owned.binary, constants.X_OK);
    } else {
      const executable = await realpath(owned.python);
      await checkTarget(executable, false, false);
      if (executable !== owned.python) {
        await checkTarget(dirname(owned.python), true, false);
        await checkTarget(join(dirname(dirname(owned.python)), "pyvenv.cfg"), false, false);
      }
      await access(owned.python, constants.X_OK);
    }
    await checkTarget(owned.root, true, true);
    if (win32Targets.length > 0) {
      const verdict = verifyWin32TargetsSecurity(win32Targets);
      if (!verdict.ok) {
        logWin32Refusal(configuration, verdict);
        throw new RecordingError(configuration, 503, formatWin32VerdictDetail(verdict));
      }
    }
  } catch (error) {
    if (error instanceof RecordingError && error.code === configuration && error.message !== configuration) {
      throw error;
    }
    throw new RecordingError(configuration);
  }

  const readers = new Set<RecorderProcess>();
  const controls = new Set<AbortController>();
  const operations = new Set<Promise<unknown>>();
  let stopped = false; let closing: Promise<void> | undefined;
  function available(signal?: AbortSignal): void {
    require(!stopped, "recording_reader_closed");
    require(!signal?.aborted, "recording_read_aborted", 499);
  }
  function failure(error: unknown, signal?: AbortSignal): RecordingError {
    if (stopped) return new RecordingError("recording_reader_closed");
    if (signal?.aborted) return new RecordingError("recording_read_aborted", 499);
    return error instanceof RecordingError && /^[a-z_]{1,80}$/.test(error.code)
      ? new RecordingError(error.code, error.status) : new RecordingError("recording_read_unavailable");
  }
  function track<T>(operation: Promise<T>): Promise<T> {
    operations.add(operation);
    void operation.finally(() => operations.delete(operation)).catch(() => undefined);
    return operation;
  }
  function close(): Promise<void> {
    if (closing) return closing;
    stopped = true;
    for (const control of controls) control.abort();
    const joining = Promise.all([...readers].map(worker => worker.terminate()));
    return closing = (async () => {
      await joining;
      // Trusted health providers must settle on abort. Do not detach a pending
      // provider behind a promise race or resolve close before its work joins.
      await Promise.allSettled([...operations]);
    })();
  }
  return {
    gateway: ownedGatewayUrl,
    status(rawBinding, signal) {
      return track((async () => {
        const binding = checkedBinding(rawBinding, ownedGatewayUrl); available(signal);
        require(controls.size < maximum, "recording_health_capacity_reached", 429);
        const control = new AbortController(); controls.add(control);
        const cancel = () => control.abort(); signal?.addEventListener("abort", cancel, { once: true });
        try {
          // Register this operation before invoking external code: callbacks may
          // synchronously close the reader, which must still join their work.
          await Promise.resolve(); available(control.signal);
          let health: unknown;
          try { health = await serviceHealth({ ...binding }, control.signal); }
          catch { throw new RecordingError("recording_health_unavailable"); }
          available(control.signal);
          object(health, ["binding", "state", "error"], "recording_health_invalid");
          const bound = checkedBinding(health.binding, binding.gateway, "recording_health_invalid");
          require(bound.agentId === binding.agentId && bound.sessionId === binding.sessionId, "recording_health_invalid");
          const quiet = ["configured", "waiting", "active", "stopped"].includes(health.state as string);
          const fault = ["retryable", "terminal", "unavailable"].includes(health.state as string);
          require(quiet && health.error === null || fault && typeof health.error === "string" && /^[a-z_]{1,80}$/.test(health.error), "recording_health_invalid");
          return { version: 1, mode, ...(mode === "direct" ? { destination: { ...target } } : {}), binding, state: health.state, error: health.error };
        } catch (error) { throw failure(error, control.signal); }
        finally { signal?.removeEventListener("abort", cancel); controls.delete(control); }
      })());
    },
    history(rawBinding, rawQuery, signal) {
      return track((async () => {
        const binding = checkedBinding(rawBinding, ownedGatewayUrl); const query = checkedQuery(rawQuery); available(signal);
        require(readers.size < maximum, "recording_read_capacity_reached", 429);
        let worker: RecorderProcess;
        try { worker = new RecorderProcess(owned, true, workerOptions); }
        catch (error) { throw failure(error, signal); }
        readers.add(worker);
        const cancel = () => { void worker.terminate(); };
        signal?.addEventListener("abort", cancel, { once: true });
        try {
          const result = checkedPage(await worker.request("history", { binding, ...(mode === "direct" ? { destination: target } : {}), query }), binding, query) as HistoryPageLike;
          await worker.close(); readers.delete(worker); available(signal);
          let successor: unknown;
          if (query.direction === "before" && result.has_after && result.after && trailingEntryNeedsSuccessorPeek(result)) {
            const peekQuery: HistoryQuery = { cursor: result.after, direction: "after", limit: 1 };
            let peekWorker: RecorderProcess | undefined;
            const cancelPeek = () => { void peekWorker?.terminate(); };
            try {
              peekWorker = new RecorderProcess(owned, true, workerOptions);
              readers.add(peekWorker);
              signal?.addEventListener("abort", cancelPeek, { once: true });
              const peek = checkedPage(await peekWorker.request("history", { binding, ...(mode === "direct" ? { destination: target } : {}), query: peekQuery }), binding, peekQuery) as HistoryPageLike;
              await peekWorker.close(); available(signal);
              successor = peek.records[0];
            } catch {
              await peekWorker?.terminate();
              successor = undefined;
            } finally {
              signal?.removeEventListener("abort", cancelPeek);
              if (peekWorker) readers.delete(peekWorker);
            }
          }
          return attachStepNumbersToHistoryPage(pruneSupersededUserInputs(result, successor));
        } catch (error) {
          await worker.terminate(); throw failure(error, signal);
        } finally {
          signal?.removeEventListener("abort", cancel);
          // Both close and terminate await actual process close, including stdio.
          readers.delete(worker);
        }
      })());
    },
    close,
  };
}

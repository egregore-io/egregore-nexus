import { createHash } from "node:crypto";

import type {
  PreparedProcessing, ProcessingDocument, ProcessingFailureCode, ProcessingFinishRequest,
  ProcessingRequest, ProcessingResolution,
} from "@shared/types";

export const PROCESSING_PROTOCOL = "nexus.processing/v1" as const;
export const PROCESSING_MAX_FRAME_BYTES = 8 * 1024 * 1024;
// A prepared frame retains two independently admitted documents plus its binding/digest.
export const PROCESSING_MAX_PREPARED_FRAME_BYTES = 2 * PROCESSING_MAX_FRAME_BYTES + 64 * 1024;
export const PROCESSING_MAX_JSON_DEPTH = 64;

/** Invocation, not a subscription. The caller owns configured worker lifecycle. */
export type LocalProcessingHandler = (request: ProcessingRequest) => Promise<unknown>;
type FailureCode = `${ProcessingFailureCode}`;
export type ProcessingFailureReason =
  | "timeout"
  | "child_exit"
  | "spawn_failed"
  | "invalid_result"
  | "invalid_request"
  | "backpressure"
  | "identity_mismatch"
  | "integrity_failure"
  | "input_rejected"
  | "writer_unavailable";

/** Secret-free structured failure. Only availability/capacity permit service-owned retry. */
export class ProcessingAdapterError extends Error {
  readonly retryable: boolean;
  readonly reason?: ProcessingFailureReason;

  constructor(readonly code: FailureCode, reason?: ProcessingFailureReason) {
    super(`local processing ${code.replaceAll("_", " ")}`);
    this.name = "ProcessingAdapterError";
    this.retryable = code === "unavailable" || code === "backpressure";
    if (reason !== undefined) this.reason = reason;
  }
}

type Failure = "invalid_request" | "invalid_result";
type JsonObject = Record<string, unknown>;

function fail(code: FailureCode): never {
  throw new ProcessingAdapterError(code);
}

function object(value: unknown, required: readonly string[], optional: readonly string[], code: Failure): JsonObject {
  if (value === null || typeof value !== "object" || Array.isArray(value)
    || ![Object.prototype, null].includes(Object.getPrototypeOf(value))) fail(code);
  const result = value as JsonObject;
  if (required.some((key) => !Object.hasOwn(result, key))
    || Object.keys(result).some((key) => !required.includes(key) && !optional.includes(key))) fail(code);
  return result;
}

function token(value: unknown, code: Failure): asserts value is string {
  if (typeof value !== "string" || !value.trim() || Buffer.byteLength(value, "utf8") > 4096
    || /[\u0000-\u001f\u007f-\u009f]/u.test(value)) fail(code);
}

/** Canonical object-key order; array/occurrence order is never sorted. */
function canonical(value: unknown, code: Failure, depth = 0, maxDepth = PROCESSING_MAX_JSON_DEPTH): string {
  if (depth > maxDepth) fail(code);
  if (value === null) return "null";
  if (typeof value === "string") {
    // JSON in Rust cannot carry unpaired UTF-16 surrogates; reject instead of re-encoding.
    for (const point of value) {
      const n = point.codePointAt(0)!;
      if (n >= 0xd800 && n <= 0xdfff) fail(code);
    }
    return JSON.stringify(value);
  }
  if (typeof value === "boolean") return String(value);
  if (typeof value === "number" && Number.isFinite(value) && Math.abs(value) <= Number.MAX_SAFE_INTEGER
    && !Object.is(value, -0)) return JSON.stringify(value);
  if (Array.isArray(value)) {
    for (let i = 0; i < value.length; i++) if (!Object.hasOwn(value, i)) fail(code);
    return `[${value.map((entry) => canonical(entry, code, depth + 1, maxDepth)).join(",")}]`;
  }
  if (value && typeof value === "object" && [Object.prototype, null].includes(Object.getPrototypeOf(value))) {
    return `{${Object.keys(value).sort().map((key) =>
      `${canonical(key, code, depth, maxDepth)}:${canonical((value as JsonObject)[key], code, depth + 1, maxDepth)}`).join(",")}}`;
  }
  return fail(code);
}

function snapshot(value: unknown, code: Failure): unknown {
  const json = canonical(value, code);
  if (Buffer.byteLength(json, "utf8") + 1 > PROCESSING_MAX_FRAME_BYTES) fail(code);
  return JSON.parse(json);
}

function validateBinding(value: unknown, code: Failure): void {
  const binding = object(value, ["agentId", "runtimeId", "sessionId"], [], code);
  for (const id of Object.values(binding)) token(id, code);
}

function validateDocument(value: unknown, event: unknown, code: Failure): asserts value is ProcessingDocument {
  const document = object(value, ["kind", "data"], ["purpose"], code);
  if (document.data === null || typeof document.data !== "object" || Array.isArray(document.data)) fail(code);
  const data = document.data as JsonObject;
  if (event === "agent.input") {
    if (document.kind !== "text" || !["prompt", "bus_delivery", "initial_prompt"].includes(document.purpose as string)) fail(code);
  } else if (event !== "agent.output" || Object.hasOwn(document, "purpose")) fail(code);
  switch (document.kind) {
    case "text": case "thinking": case "user_input":
      if (typeof data.text !== "string") fail(code);
      break;
    // Provider metadata is not a Nexus identity token; keep partial source updates intact.
    case "tool_call":
      if (typeof data.id !== "string" || (Object.hasOwn(data, "tool") && typeof data.tool !== "string")) fail(code);
      break;
    case "plan":
      if ((!Object.hasOwn(data, "text") && !Object.hasOwn(data, "entries"))
        || (Object.hasOwn(data, "text") && typeof data.text !== "string")
        || (Object.hasOwn(data, "entries") && !Array.isArray(data.entries))) fail(code);
      break;
    case "commands": if (!Array.isArray(data.commands)) fail(code); break;
    case "turn_end": break; // Portable lifecycle metadata remains entirely read-only.
    case "compaction": // T-395 keyed compaction lifecycle, read-only like turn_end.
      if (typeof data.operationId !== "string" || !data.operationId
        || !["started", "ended", "cleared"].includes(data.phase as string)) fail(code);
      break;
    case "delivery_status": break; // T-1422 tiered delivery/error status, read-only like turn_end.
    default: fail(code);
  }
}

/** Strict before invoking user code. Unknown routing/authority fields never disappear silently. */
export function parseProcessingRequest(raw: unknown): ProcessingRequest {
  const req = object(snapshot(raw, "invalid_request"),
    ["protocol", "requestId", "invocationId", "generation", "event", "binding", "document"], [], "invalid_request");
  if (req.protocol !== PROCESSING_PROTOCOL) fail("invalid_request");
  for (const key of ["requestId", "invocationId", "generation"]) token(req[key], "invalid_request");
  validateBinding(req.binding, "invalid_request");
  validateDocument(req.document, req.event, "invalid_request");
  return req as unknown as ProcessingRequest;
}

function resolution(request: ProcessingRequest, raw: unknown): ProcessingResolution {
  const response = object(snapshot(raw, "invalid_result"),
    ["protocol", "requestId", "invocationId", "generation", "result"], [], "invalid_result");
  if (response.protocol !== PROCESSING_PROTOCOL) fail("invalid_result");
  for (const key of ["requestId", "invocationId", "generation"] as const) {
    if (response[key] !== request[key]) fail("identity_mismatch");
  }
  const value = response.result;
  if (!value || typeof value !== "object" || Array.isArray(value)) fail("invalid_result");
  const action = (value as JsonObject).action;
  if (action === "continue") {
    object(value, ["action"], [], "invalid_result");
    return { action: "continue", document: structuredClone(request.document) } as ProcessingResolution;
  }
  if (action === "reject_input") {
    const rejected = object(value, ["action", "reason"], [], "invalid_result");
    token(rejected.reason, "invalid_result");
    if (request.event !== "agent.input" || Buffer.byteLength(rejected.reason as string, "utf8") > 256) fail("invalid_result");
    return { action: "reject_input", document: structuredClone(request.document), rejectionReason: rejected.reason } as ProcessingResolution;
  }
  if (action !== "replace") fail("invalid_result");
  const replaced = object(value, ["action", "document"], [], "invalid_result");
  validateDocument(replaced.document, request.event, "invalid_result");
  const document = replaced.document;
  if (document.kind !== request.document.kind || document.purpose !== request.document.purpose) fail("invalid_result");
  const editable: string[] = ["text", "thinking", "user_input"].includes(document.kind) ? ["text"]
    : document.kind === "plan" ? ["text", "entries"] : document.kind === "tool_call" ? ["title", "input", "output"] : [];
  const before = structuredClone(request.document.data);
  const after = structuredClone(document.data);
  for (const field of editable) {
    if (Object.hasOwn(before, field) !== Object.hasOwn(after, field)) fail("invalid_result");
    delete before[field]; delete after[field];
  }
  if (canonical(before, "invalid_result") !== canonical(after, "invalid_result")) fail("invalid_result");
  return { action: "continue", document } as ProcessingResolution;
}

/** Content-only phase. No writer, SDK Client, network request or native import occurs here.
 * Persistent result caching/worker supervision belongs to the owning service, not this adapter.
 */
export async function prepareProcessing(raw: unknown, handler: LocalProcessingHandler | null): Promise<PreparedProcessing> {
  const request = parseProcessingRequest(raw);
  let result: ProcessingResolution = { action: "continue", document: structuredClone(request.document) } as ProcessingResolution;
  if (handler) {
    let response: unknown;
    try { response = await handler(structuredClone(request)); }
    catch (error) {
      if (error instanceof ProcessingAdapterError) throw error;
      return fail("unavailable");
    }
    result = resolution(request, response);
  }
  const prepared = {
    protocol: PROCESSING_PROTOCOL, invocationId: request.invocationId, generation: request.generation,
    event: request.event, binding: request.binding, originalDocument: request.document,
    resolution: result, handlerApplied: handler !== null,
  };
  // resolution.document adds one level relative to the request document.
  const json = canonical(prepared, "invalid_result", 0, PROCESSING_MAX_JSON_DEPTH + 1);
  const complete = { ...prepared, preparedDigest: createHash("sha256").update(json, "utf8").digest("hex") } as PreparedProcessing;
  if (Buffer.byteLength(canonical(complete, "invalid_result", 0, PROCESSING_MAX_JSON_DEPTH + 1), "utf8") + 1
    > PROCESSING_MAX_PREPARED_FRAME_BYTES) fail("invalid_result");
  return complete;
}

/** Durable-read boundary: digest verification alone does not validate stored schema or booleans. */
export function validatePreparedProcessing(raw: unknown): PreparedProcessing {
  const json = canonical(raw, "invalid_result", 0, PROCESSING_MAX_JSON_DEPTH + 1);
  if (Buffer.byteLength(json, "utf8") + 1 > PROCESSING_MAX_PREPARED_FRAME_BYTES) fail("invalid_result");
  const value = object(JSON.parse(json), ["protocol", "invocationId", "generation", "event", "binding",
    "originalDocument", "resolution", "handlerApplied", "preparedDigest"], [], "invalid_result");
  if (typeof value.handlerApplied !== "boolean" || typeof value.preparedDigest !== "string"
    || !/^[a-f0-9]{64}$/.test(value.preparedDigest)) fail("invalid_result");
  const request = parseProcessingRequest({ protocol: value.protocol, requestId: "durable_validation",
    invocationId: value.invocationId, generation: value.generation, event: value.event,
    binding: value.binding, document: value.originalDocument });
  const resolved = object(value.resolution, ["action", "document"], ["rejectionReason"], "invalid_result");
  let result: unknown;
  if (resolved.action === "reject_input") {
    result = { action: "reject_input", reason: resolved.rejectionReason };
  } else if (resolved.action === "continue" && !Object.hasOwn(resolved, "rejectionReason")) {
    result = value.handlerApplied ? { action: "replace", document: resolved.document } : { action: "continue" };
  } else fail("invalid_result");
  const checked = resolution(request, { protocol: request.protocol, requestId: request.requestId,
    invocationId: request.invocationId, generation: request.generation, result });
  if (canonical(checked, "invalid_result") !== canonical(resolved, "invalid_result")
    || (!value.handlerApplied && checked.action !== "continue")) fail("invalid_result");
  const { preparedDigest, ...content } = value;
  const actual = createHash("sha256").update(canonical(content, "invalid_result", 0, PROCESSING_MAX_JSON_DEPTH + 1), "utf8").digest("hex");
  if (actual !== preparedDigest) fail("integrity_failure");
  return value as unknown as PreparedProcessing;
}

/** Direct ordering seam for a caller-owned destination. This is not a durable retry engine.
 * The writer must use prepared identity/digest and reconcile its own verified receipts.
 */
export async function processThenWrite<T>(raw: unknown, handler: LocalProcessingHandler | null,
  writer: (prepared: PreparedProcessing) => Promise<T>): Promise<T> {
  const prepared = await prepareProcessing(raw, handler);
  if (prepared.resolution.action === "reject_input") fail("input_rejected");
  return writer(prepared);
}

/** Validate Core-owned finish against preparation. This does not verify a native receipt;
 * destination adapters must perform that verification before returning their disposition.
 */
export function validateProcessingFinish(prepared: PreparedProcessing, raw: unknown): ProcessingFinishRequest {
  const finish = object(snapshot(raw, "invalid_request"),
    ["protocol", "requestId", "invocationId", "generation", "preparedDigest", "binding", "core"], [], "invalid_request");
  if (finish.protocol !== PROCESSING_PROTOCOL) fail("invalid_request");
  token(finish.requestId, "invalid_request");
  validateBinding(finish.binding, "invalid_request");
  if (finish.invocationId !== prepared.invocationId || finish.generation !== prepared.generation
    || canonical(finish.binding, "invalid_request") !== canonical(prepared.binding, "invalid_request")) fail("identity_mismatch");
  const { preparedDigest, ...content } = prepared;
  const actual = createHash("sha256").update(canonical(content, "invalid_request", 0, PROCESSING_MAX_JSON_DEPTH + 1), "utf8").digest("hex");
  if (actual !== preparedDigest || finish.preparedDigest !== actual) fail("integrity_failure");
  const core = object(finish.core, ["kind", "receipt"], [], "invalid_request");
  if (!core.receipt || typeof core.receipt !== "object" || Array.isArray(core.receipt) || !Object.keys(core.receipt).length) fail("invalid_request");
  const expected = prepared.resolution.action === "reject_input" ? "rejected"
    : prepared.event === "agent.output" ? "stored" : "native_accepted";
  if (core.kind !== expected) fail("invalid_request");
  return finish as unknown as ProcessingFinishRequest;
}

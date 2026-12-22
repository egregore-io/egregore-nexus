import { createHash } from "node:crypto";
import type { Client, Row, Transaction } from "@libsql/client";
import type { PreparedProcessing, ProcessingRequest } from "@shared/types";
import { parseProcessingRequest, ProcessingAdapterError, validatePreparedProcessing, validateProcessingFinish } from "./processingAdapter";
import { processingLimits } from "./processingTypes";
import type { ProcessingDestination, ProcessingHandoffOutcome, ProcessingJob, ProcessingLimits,
  ProcessingSideWork, ProcessingRelease, StoredProcessingJob, StoredProcessingSideWork } from "./processingTypes";

const codes = new Set(["unavailable", "backpressure", "invalid_request", "invalid_result", "identity_mismatch", "integrity_failure", "input_rejected"]);
function integrity(): never { throw new ProcessingAdapterError("integrity_failure"); }
function keys(value: unknown, required: string[], optional: string[] = []): asserts value is Record<string, unknown> {
  if (!value || typeof value !== "object" || Array.isArray(value) || Object.getPrototypeOf(value) !== Object.prototype
    || required.some(key => !Object.hasOwn(value, key)) || Object.keys(value).some(key => !required.includes(key) && !optional.includes(key))) integrity();
}
/** Stored JSON is canonical, so duplicate keys/noncanonical encodings are never trusted. */
export function processingJson(value: unknown, depth = 0): string {
  if (depth > 72) integrity();
  if (Array.isArray(value)) return `[${value.map(entry => processingJson(entry, depth + 1)).join(",")}]`;
  if (value !== null && typeof value === "object") return `{${Object.keys(value).sort()
    .map(key => `${JSON.stringify(key)}:${processingJson((value as Record<string, unknown>)[key], depth + 1)}`).join(",")}}`;
  const json = JSON.stringify(value); if (json === undefined) integrity(); return json;
}
function identity(request: ProcessingRequest): string { const { requestId: _attempt, ...work } = request; return processingJson(work); }
function digest(json: string): string { return createHash("sha256").update(json).digest("hex"); }
function finishDigest(value: unknown): string {
  const { requestId: _attempt, ...fact } = value as Record<string, unknown>; return digest(processingJson(fact));
}
export function processingLane(request: Pick<ProcessingRequest, "binding">): string { return processingJson(request.binding); }
export function destinationKey(destination: ProcessingDestination): string { return processingJson(destination); }
function bytes(record: unknown, id: string, lane: string): number {
  const { attempts: _attempts, nextRetry: _next, error: _error, terminal: _terminal, state: _state, ...body } = record as Record<string, unknown>;
  // Fixed reserved retry/state metadata prevents a full queue from starving its own settlement.
  return Buffer.byteLength(processingJson(body)) + Buffer.byteLength(id) + Buffer.byteLength(lane) + 512;
}
function retry(value: Record<string, unknown>): void {
  if (typeof value.attempts !== "number" || !Number.isSafeInteger(value.attempts) || value.attempts < 0
    || typeof value.nextRetry !== "number" || !Number.isSafeInteger(value.nextRetry) || value.nextRetry < 0
    || (Object.hasOwn(value, "error") && !codes.has(value.error as string))) integrity();
}
function destination(value: unknown): asserts value is ProcessingDestination {
  keys(value, ["identity", "generation"]);
  for (const field of Object.values(value)) if (typeof field !== "string" || !field.trim()
    || Buffer.byteLength(field) > 4096 || /[\u0000-\u001f\u007f-\u009f]/u.test(field)) integrity();
}
function outcome(value: unknown): asserts value is ProcessingHandoffOutcome {
  if (!value || typeof value !== "object") integrity();
  const kind = (value as Record<string, unknown>).kind;
  if (kind === "not_configured") keys(value, ["kind"]);
  else if (kind === "accepted") {
    keys(value, ["kind", "handoffId"]); if (typeof value.handoffId !== "string" || !/^handoff_[a-f0-9]{64}$/.test(value.handoffId)) integrity();
  } else if (kind === "not_admitted") {
    keys(value, ["kind", "reason"]); if (!["capacity", "configuration_unavailable"].includes(value.reason as string)) integrity();
  } else integrity();
}
function validateJob(value: unknown): ProcessingJob {
  keys(value, ["request", "workDigest", "attempts", "nextRetry"], ["prepared", "finish", "finishDigest", "outcome", "terminal", "error", "destination"]); retry(value);
  const request = parseProcessingRequest(value.request);
  if (value.workDigest !== digest(identity(request))) integrity();
  if (Object.hasOwn(value, "terminal") && (value.terminal !== true || !value.error || value.prepared)) integrity();
  if (value.prepared) {
    const prepared = validatePreparedProcessing(value.prepared);
    if (identity(request) !== identity({ ...request, protocol: prepared.protocol, invocationId: prepared.invocationId,
      generation: prepared.generation, event: prepared.event, binding: prepared.binding, document: prepared.originalDocument })) integrity();
    if (value.finish) {
      const finish = validateProcessingFinish(prepared, value.finish); outcome(value.outcome);
      if (value.finishDigest !== finishDigest(finish)) integrity();
      if (value.outcome.kind === "not_configured") { if (Object.hasOwn(value, "destination")) integrity(); }
      else {
        destination(value.destination);
        if (value.outcome.kind === "accepted" && value.outcome.handoffId !== handoffId(prepared, finish.core, value.destination)) integrity();
      }
    } else if (["outcome", "finish", "finishDigest", "destination"].some(key => Object.hasOwn(value, key))) integrity();
  } else if (["prepared", "finish", "finishDigest", "outcome", "destination"].some(key => Object.hasOwn(value, key))) integrity();
  return value as unknown as ProcessingJob;
}
function handoffId(prepared: PreparedProcessing, core: unknown, target: ProcessingDestination): string {
  return `handoff_${createHash("sha256").update(processingJson({ prepared, core, destination: target })).digest("hex")}`;
}
function validateSide(value: unknown): ProcessingSideWork {
  keys(value, ["payload", "state", "attempts", "nextRetry"], ["error"]); retry(value);
  if (!["pending", "completed", "terminal"].includes(value.state as string) || (value.state === "terminal" && !value.error)) integrity();
  const payload = value.payload;
  keys(payload, ["protocol", "handoffId", "invocationId", "generation", "event", "binding", "preparedDigest", "prepared", "core", "destination"]);
  if (payload.protocol !== "nexus.processing.handoff/v1") integrity(); destination(payload.destination);
  const prepared = validatePreparedProcessing(payload.prepared);
  validateProcessingFinish(prepared, { protocol: prepared.protocol, requestId: "durable_handoff_validation",
    invocationId: payload.invocationId, generation: payload.generation, binding: payload.binding,
    preparedDigest: payload.preparedDigest, core: payload.core });
  if (payload.event !== prepared.event || payload.handoffId !== handoffId(prepared, payload.core, payload.destination)) integrity();
  return value as unknown as ProcessingSideWork;
}
function read<T>(row: Row, side: boolean): T {
  try {
    if (typeof row.record_json !== "string" || typeof row.sequence !== "number" || !Number.isSafeInteger(row.sequence)
      || row.sequence < 1 || typeof row.byte_count !== "number" || typeof row.lane !== "string") integrity();
    if (typeof row.record_digest !== "string" || row.record_digest !== digest(row.record_json)) integrity();
    const parsed: unknown = JSON.parse(row.record_json); if (processingJson(parsed) !== row.record_json) integrity();
    const record = side ? validateSide(parsed) : validateJob(parsed);
    const id = side ? (record as ProcessingSideWork).payload.handoffId : (record as ProcessingJob).request.invocationId;
    const lane = side ? `${destinationKey((record as ProcessingSideWork).payload.destination)}:${processingLane((record as ProcessingSideWork).payload)}` : processingLane((record as ProcessingJob).request);
    if (id !== row[side ? "handoff_id" : "invocation_id"] || lane !== row.lane || row.byte_count !== bytes(record, id, lane)) integrity();
    return { ...record, sequence: row.sequence, lane } as T;
  } catch { return integrity(); }
}

/** Short transactions only; never hold SQLite across user callbacks.
 * A crashed admitted callback may rerun arbitrary external side effects. A persisted preparation
 * is reused exactly. Main release is the Core owner's promise to never retry/reuse this work ID;
 * there is intentionally no forever-growing tombstone ledger. Side ownership survives release.
 */
export class ProcessingStore {
  readonly limits: ProcessingLimits;
  private tail = Promise.resolve();
  private queued = 0;
  private lastJobSequence = 0;
  private lastSideSequence = 0;
  constructor(private readonly db: Client, limits: Partial<ProcessingLimits> = {}) { this.limits = processingLimits(limits); }
  private run<T>(operation: (tx: Transaction) => Promise<T>): Promise<T> {
    // Control transactions have a separate small bound; side settlement cannot consume a
    // downward-configured single-item main queue's entire admission/control capacity.
    if (this.queued >= 64) return Promise.reject(new ProcessingAdapterError("backpressure"));
    this.queued++;
    const result = this.tail.then(async () => {
      const tx = await this.db.transaction("write");
      try { const value = await operation(tx); await tx.commit(); return value; }
      catch (error) { await tx.rollback(); throw error; } finally { tx.close(); }
    });
    this.tail = result.then(() => {}, () => {}); return result.finally(() => { this.queued--; });
  }
  private async readTable<T extends StoredProcessingJob | StoredProcessingSideWork>(
    tx: Transaction,
    side: boolean,
  ): Promise<T[]> {
    await this.validateBudget(tx, side);
    const table = side ? "gateway_processing_handoffs" : "gateway_processing_jobs";
    const maxItems = side ? this.limits.optionalItems : this.limits.mainItems;
    const pageLimit = 250;
    const all: T[] = [];
    let afterSequence: number | undefined;
    for (;;) {
      const page = (await tx.execute(
        afterSequence === undefined
          ? {
              sql: `SELECT * FROM ${table} ORDER BY sequence LIMIT ?`,
              args: [pageLimit],
            }
          : {
              sql: `SELECT * FROM ${table} WHERE sequence > ? ORDER BY sequence LIMIT ?`,
              args: [afterSequence, pageLimit],
            },
      )).rows;
      if (page.length === 0) break;
      for (const row of page) {
        all.push(read<T>(row, side));
        if (all.length > maxItems) integrity();
      }
      const lastSeq = all[all.length - 1]!.sequence;
      if (afterSequence !== undefined && lastSeq <= afterSequence) integrity();
      afterSequence = lastSeq;
    }
    return all;
  }
  private jobs(tx: Transaction): Promise<StoredProcessingJob[]> {
    return this.readTable<StoredProcessingJob>(tx, false);
  }
  private sides(tx: Transaction): Promise<StoredProcessingSideWork[]> {
    return this.readTable<StoredProcessingSideWork>(tx, true);
  }
  private async validateBudget(tx: Transaction, side: boolean): Promise<void> {
    const table = side ? "gateway_processing_handoffs" : "gateway_processing_jobs"; const l = this.limits;
    // Inspect counts/UTF8 sizes in SQLite before materializing potentially corrupt large JSON.
    const global = (await tx.execute(`SELECT COUNT(*) AS items,
      COALESCE(SUM(MAX(byte_count,length(CAST(record_json AS BLOB)))),0) AS bytes FROM ${table}`)).rows[0]!;
    if (typeof global.items !== "number" || typeof global.bytes !== "number"
      || global.items > (side ? l.optionalItems : l.mainItems) || global.bytes > (side ? l.optionalBytes : l.mainBytes)) integrity();
    const lane = await tx.execute({ sql: `SELECT 1 FROM ${table} GROUP BY lane
      HAVING COUNT(*) > ? OR SUM(MAX(byte_count,length(CAST(record_json AS BLOB)))) > ? LIMIT 1`,
      args: [side ? l.optionalLaneItems : l.laneItems, side ? l.optionalLaneBytes : l.laneBytes] });
    if (lane.rows.length) integrity();
  }
  private fitsBudget(
    rows: readonly (StoredProcessingJob | StoredProcessingSideWork)[],
    record: ProcessingJob | ProcessingSideWork,
    replacing: boolean,
    side = false,
  ): boolean {
    const id = side ? (record as ProcessingSideWork).payload.handoffId : (record as ProcessingJob).request.invocationId;
    const lane = side ? `${destinationKey((record as ProcessingSideWork).payload.destination)}:${processingLane((record as ProcessingSideWork).payload)}` : processingLane((record as ProcessingJob).request);
    const remaining = rows.filter(row => side ? (row as StoredProcessingSideWork).payload.handoffId !== id : (row as StoredProcessingJob).request.invocationId !== id);
    const cost = (row: StoredProcessingJob | StoredProcessingSideWork) => {
      const { sequence: _sequence, lane: ownLane, ...content } = row;
      const ownId = side ? (row as StoredProcessingSideWork).payload.handoffId : (row as StoredProcessingJob).request.invocationId;
      return bytes(content, ownId, ownLane);
    };
    const l = this.limits; const sameLane = remaining.filter(row => row.lane === lane); const size = bytes(record, id, lane);
    return remaining.length + 1 <= (side ? l.optionalItems : l.mainItems)
      && sameLane.length + 1 <= (side ? l.optionalLaneItems : l.laneItems)
      && remaining.reduce((sum, row) => sum + cost(row), size) <= (side ? l.optionalBytes : l.mainBytes)
      && sameLane.reduce((sum, row) => sum + cost(row), size) <= (side ? l.optionalLaneBytes : l.laneBytes)
      && (!replacing || remaining.length === rows.length - 1);
  }
  private async write(
    tx: Transaction,
    record: ProcessingJob | ProcessingSideWork,
    replacing: boolean,
    side: boolean,
    existingRows: readonly (StoredProcessingJob | StoredProcessingSideWork)[],
  ): Promise<StoredProcessingJob | StoredProcessingSideWork> {
    if (!this.fitsBudget(existingRows, record, replacing, side)) throw new ProcessingAdapterError("backpressure");
    const id = side ? (record as ProcessingSideWork).payload.handoffId : (record as ProcessingJob).request.invocationId;
    const lane = side ? `${destinationKey((record as ProcessingSideWork).payload.destination)}:${processingLane((record as ProcessingSideWork).payload)}` : processingLane((record as ProcessingJob).request);
    const table = side ? "gateway_processing_handoffs" : "gateway_processing_jobs"; const idColumn = side ? "handoff_id" : "invocation_id";
    const json = processingJson(record);
    let sequence = 0;
    if (replacing) {
      const existing = existingRows.find(row => side
        ? (row as StoredProcessingSideWork).payload.handoffId === id
        : (row as StoredProcessingJob).request.invocationId === id);
      if (!existing) integrity();
      sequence = existing.sequence;
    } else {
      const maxSeq = existingRows.reduce((max, row) => Math.max(max, row.sequence), 0);
      const prev = side ? this.lastSideSequence : this.lastJobSequence;
      sequence = Math.max(maxSeq, prev) + 1;
    }
    const result = await tx.execute({ sql: replacing ? `UPDATE ${table} SET record_json=?,record_digest=?,byte_count=? WHERE ${idColumn}=?`
      : `INSERT INTO ${table}(sequence,record_json,record_digest,byte_count,${idColumn},lane) VALUES(?,?,?,?,?,?)`,
      args: replacing ? [json, digest(json), bytes(record, id, lane), id] : [sequence, json, digest(json), bytes(record, id, lane), id, lane] });
    if (result.rowsAffected !== 1) integrity();
    if (!replacing) {
      if (side) this.lastSideSequence = sequence;
      else this.lastJobSequence = sequence;
    }
    return { ...record, sequence, lane } as StoredProcessingJob | StoredProcessingSideWork;
  }
  admit(raw: unknown): Promise<StoredProcessingJob> {
    const request = parseProcessingRequest(raw);
    return this.run(async tx => {
      const existingRows = await this.jobs(tx);
      const existing = existingRows.find(row => row.request.invocationId === request.invocationId);
      if (existing) { if (identity(existing.request) !== identity(request)) throw new ProcessingAdapterError("identity_mismatch"); return existing; }
      return (await this.write(
        tx,
        { request, workDigest: digest(identity(request)), attempts: 0, nextRetry: 0 },
        false,
        false,
        existingRows,
      )) as StoredProcessingJob;
    });
  }
  get(id: string): Promise<StoredProcessingJob | undefined> { return this.run(async tx => (await this.jobs(tx)).find(row => row.request.invocationId === id)); }
  listJobs(): Promise<StoredProcessingJob[]> { return this.run(tx => this.jobs(tx)); }
  listHandoffs(): Promise<StoredProcessingSideWork[]> { return this.run(tx => this.sides(tx)); }
  savePrepared(id: string, raw: unknown): Promise<void> {
    const prepared = validatePreparedProcessing(raw);
    return this.run(async tx => {
      const existingRows = await this.jobs(tx);
      const row = existingRows.find(job => job.request.invocationId === id); if (!row) integrity();
      const { sequence: _sequence, lane: _lane, ...record } = row;
      if (row.prepared) { if (processingJson(row.prepared) !== processingJson(prepared)) integrity(); return; }
      await this.write(tx, validateJob({ ...record, prepared }), true, false, existingRows);
    });
  }
  updateJob(id: string, change: Pick<ProcessingJob, "attempts" | "nextRetry" | "error" | "terminal">): Promise<void> {
    return this.run(async tx => {
      const existingRows = await this.jobs(tx);
      const row = existingRows.find(job => job.request.invocationId === id); if (!row) integrity();
      const { sequence: _sequence, lane: _lane, ...record } = row;
      await this.write(tx, validateJob({ ...record, ...change }), true, false, existingRows);
    });
  }
  finish(raw: unknown, target: ProcessingDestination | undefined, available: boolean): Promise<ProcessingHandoffOutcome> {
    return this.run(async tx => {
      const id = (raw as { invocationId?: unknown })?.invocationId;
      const existingJobs = await this.jobs(tx);
      const row = existingJobs.find(job => job.request.invocationId === id);
      if (!row?.prepared) throw new ProcessingAdapterError("invalid_request");
      const finish = validateProcessingFinish(row.prepared, raw);
      if (row.finish) {
        const { requestId: _a, ...previous } = row.finish; const { requestId: _b, ...current } = finish;
        if (processingJson(previous) !== processingJson(current)) throw new ProcessingAdapterError("identity_mismatch");
        return row.outcome!;
      }
      // Read ALL needed state BEFORE buffering any writes (PluginDbClientAdapter forbids
      // interleaved SELECT after uncommitted writes inside a transaction).
      let result: ProcessingHandoffOutcome = { kind: "not_configured" };
      let pendingSide: { side: ProcessingSideWork; existingSides: StoredProcessingSideWork[] } | undefined;
      if (target) {
        destination(target);
        if (!available) result = { kind: "not_admitted", reason: "configuration_unavailable" };
        else {
          const existingSides = await this.sides(tx);
          const prepared = row.prepared;
          const payload = { protocol: "nexus.processing.handoff/v1" as const,
            handoffId: handoffId(prepared, finish.core, target), invocationId: prepared.invocationId,
            generation: prepared.generation, event: prepared.event, binding: prepared.binding,
            preparedDigest: prepared.preparedDigest, prepared, core: finish.core, destination: target };
          const side: ProcessingSideWork = { payload, state: "pending", attempts: 0, nextRetry: 0 };
          if (this.fitsBudget(existingSides, side, false, true)) {
            pendingSide = { side, existingSides };
            result = { kind: "accepted", handoffId: payload.handoffId };
          } else result = { kind: "not_admitted", reason: "capacity" };
        }
      }
      const { sequence: _sequence, lane: _lane, ...record } = row;
      const updatedJob: ProcessingJob = {
        ...record,
        finish,
        finishDigest: finishDigest(finish),
        outcome: result,
        ...(target ? { destination: target } : {}),
      };
      if (!this.fitsBudget(existingJobs, updatedJob, true, false)) {
        throw new ProcessingAdapterError("backpressure");
      }
      if (pendingSide) {
        await this.write(tx, pendingSide.side, false, true, pendingSide.existingSides);
      }
      await this.write(tx, updatedJob, true, false, existingJobs);
      return result;
    });
  }
  release(raw: ProcessingRelease): Promise<void> {
    return this.run(async tx => {
      keys(raw, ["invocationId", "generation"], ["preparedDigest", "workDigest"]);
      const row = (await this.jobs(tx)).find(job => job.request.invocationId === raw.invocationId);
      if (!row) throw new ProcessingAdapterError("invalid_request");
      if (row.request.generation !== raw.generation || (row.prepared
        ? raw.preparedDigest !== row.prepared.preparedDigest || Object.hasOwn(raw, "workDigest")
        : raw.workDigest !== row.workDigest || Object.hasOwn(raw, "preparedDigest"))) throw new ProcessingAdapterError("identity_mismatch");
      await tx.execute({ sql: "DELETE FROM gateway_processing_jobs WHERE invocation_id=?", args: [raw.invocationId] });
    });
  }
  updateHandoff(id: string, change: Pick<ProcessingSideWork, "attempts" | "nextRetry" | "state" | "error">): Promise<void> {
    return this.run(async tx => {
      const existingSides = await this.sides(tx);
      const row = existingSides.find(side => side.payload.handoffId === id); if (!row) integrity();
      const { sequence: _sequence, lane: _lane, ...record } = row;
      await this.write(tx, validateSide({ ...record, ...change }), true, true, existingSides);
    });
  }
  /** Side owner promises no replay after explicit retirement of a settled outcome. */
  releaseHandoff(id: string): Promise<void> {
    return this.run(async tx => {
      const row = (await this.sides(tx)).find(side => side.payload.handoffId === id);
      if (!row || row.state === "pending") throw new ProcessingAdapterError("invalid_request");
      await tx.execute({ sql: "DELETE FROM gateway_processing_handoffs WHERE handoff_id=?", args: [id] });
    });
  }
}

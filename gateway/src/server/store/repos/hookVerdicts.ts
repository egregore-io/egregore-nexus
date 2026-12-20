import { createHash } from "node:crypto";

import type { Client } from "@libsql/client";

import { allocateDurableSequenceId } from "../durableSequences";

export type HookVerdictAction = "allow" | "block" | "modify";

export interface HookVerdictDiffSummary {
  hookId: string;
  rawBytes: number;
  modifiedBytes: number;
  addedPaths: string[];
  removedPaths: string[];
  changedPaths: string[];
  truncated: boolean;
}

export interface HookVerdictRecord {
  id: number;
  laneKey: string;
  seq: number;
  invocationId: string;
  hookId: string;
  verdict: HookVerdictAction;
  reason: string | null;
  timedOut: boolean;
  durationMs: number;
  rawSha256: string;
  modifiedSha256: string | null;
  diffSummary: HookVerdictDiffSummary | null;
  createdMs: number;
}

export type NewHookVerdictRecord = Omit<HookVerdictRecord, "id">;

export interface HookVerdictStore {
  recordVerdict(verdict: NewHookVerdictRecord): Promise<HookVerdictRecord>;
  listByLane(laneKey: string, options?: { afterSeq?: number; limit?: number }): Promise<HookVerdictRecord[]>;
  listByHook(hookId: string, limit?: number): Promise<HookVerdictRecord[]>;
  listRecent(limit?: number): Promise<HookVerdictRecord[]>;
}

const SAFE_ID_RE = /^[A-Za-z0-9._:-]{1,128}$/;
const SHA256_HEX_RE = /^[0-9a-f]{64}$/;
const MAX_LANE_KEY_LENGTH = 512;
const MAX_DIFF_PATHS = 64;
const MAX_DIFF_DEPTH = 8;

/** Compute SHA-256 hex digest of a payload buffer or UTF-8 string. */
export function sha256Hex(payload: Buffer | Uint8Array | string): string {
  const bytes = typeof payload === "string" ? Buffer.from(payload, "utf8") : payload;
  return createHash("sha256").update(bytes).digest("hex");
}

// Diagnostic vocabulary is owned by Gateway, never extended by hook output.
const SAFE_VERDICT_REASONS = new Set([
  "policy_reason_redacted", "policy_blocked", "hook_error", "hook_timeout",
  "hook_spawn_error", "hook_crashed", "hook_stdout_limit", "hook_stderr_limit",
  "hook_aborted", "malformed_verdict", "modify_identity_violation", "payload_too_large",
  "chain_timeout", "timeout_fail_open", "error_fail_open", "lane_identity_mismatch",
]);

// Only concrete schema fields are readable. Extension keys, map keys, array
// entries and arbitrary repository-input paths are represented by hashes.
const SAFE_DIFF_PATHS = new Set([
  "$", "protocol", "invocationId", "binding", "binding.agentId", "binding.sessionId",
  "document", "document.kind", "document.text",
  "frame", "frame.epoch", "frame.id", "frame.cursor", "frame.lane", "frame.event",
  "frame.event.sessionId", "frame.event.kind", "frame.event.data",
  "frame.event.data.text",
]);
const HASHED_DIFF_PATH_RE = /^\[path:[0-9a-f]{64}\]$/;

/** Redact all diagnostics outside the closed Gateway reason vocabulary. */
export function sanitizeVerdictReason(
  reason: unknown,
  fallback: string | null = null,
): string | null {
  const safeFallback = fallback === null || SAFE_VERDICT_REASONS.has(fallback)
    ? fallback : "policy_reason_redacted";
  if (reason === undefined || reason === null || reason === "") return safeFallback;
  return typeof reason === "string" && SAFE_VERDICT_REASONS.has(reason)
    ? reason : "policy_reason_redacted";
}

function sanitizeDiffPath(path: unknown): string {
  if (typeof path !== "string") return "[path:redacted]";
  if (SAFE_DIFF_PATHS.has(path) || HASHED_DIFF_PATH_RE.test(path)) return path;
  return `[path:${sha256Hex(path)}]`;
}

function structuralPath(segments: readonly string[]): string {
  if (segments.length === 0) return "$";
  const path = segments.join(".");
  if (segments.every(segment => !segment.includes(".")) && SAFE_DIFF_PATHS.has(path)) return path;
  // Hash the original segmented path: a dynamic key containing dots cannot
  // masquerade as a fixed nested field, and no dynamic key is emitted verbatim.
  return `[path:${sha256Hex(JSON.stringify(segments))}]`;
}

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  if (!value || typeof value !== "object" || Array.isArray(value)) return false;
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

/**
 * Compute a strictly secret-free structural diff summary between two payloads.
 * Only JSON structural paths and byte counts are recorded — never field values.
 */
export function buildSecretFreeDiffSummary(
  beforePayload: unknown,
  afterPayload: unknown,
  hookId: string,
  beforeBytes?: number,
  afterBytes?: number,
): HookVerdictDiffSummary {
  assertToken(hookId, "hookId");
  const rawBytes = beforeBytes ?? Buffer.byteLength(JSON.stringify(beforePayload) ?? "", "utf8");
  const modifiedBytes = afterBytes ?? Buffer.byteLength(JSON.stringify(afterPayload) ?? "", "utf8");
  const addedPaths: string[] = [];
  const removedPaths: string[] = [];
  const changedPaths: string[] = [];
  let truncated = false;

  const totalPaths = (): number => addedPaths.length + removedPaths.length + changedPaths.length;

  const pushPath = (target: string[], path: string): boolean => {
    if (totalPaths() >= MAX_DIFF_PATHS) {
      truncated = true;
      return false;
    }
    target.push(path);
    return true;
  };

  const walk = (before: unknown, after: unknown, segments: string[], depth: number): void => {
    const path = structuralPath(segments);
    if (Object.is(before, after)) return;
    if (totalPaths() >= MAX_DIFF_PATHS) {
      truncated = true;
      return;
    }
    if (depth >= MAX_DIFF_DEPTH) {
      truncated = true;
      pushPath(changedPaths, path || "$");
      return;
    }
    if (isPlainRecord(before) && isPlainRecord(after)) {
      const keys = new Set([...Object.keys(before), ...Object.keys(after)]);
      const sorted = [...keys].sort();
      for (const key of sorted) {
        const childSegments = [...segments, key];
        const childPath = structuralPath(childSegments);
        const inBefore = Object.prototype.hasOwnProperty.call(before, key);
        const inAfter = Object.prototype.hasOwnProperty.call(after, key);
        if (!inBefore && inAfter) {
          if (!pushPath(addedPaths, childPath)) return;
        } else if (inBefore && !inAfter) {
          if (!pushPath(removedPaths, childPath)) return;
        } else {
          walk(before[key], after[key], childSegments, depth + 1);
        }
      }
      return;
    }
    if (Array.isArray(before) && Array.isArray(after)) {
      if (before.length !== after.length) {
        pushPath(changedPaths, structuralPath([...segments, "[]"]));
        return;
      }
      for (let i = 0; i < before.length; i++) {
        if (JSON.stringify(before[i]) !== JSON.stringify(after[i])) {
          if (!pushPath(changedPaths, structuralPath([...segments, `[${i}]`]))) return;
        }
      }
      return;
    }
    pushPath(changedPaths, path || "$");
  };

  walk(beforePayload, afterPayload, [], 0);
  return {
    hookId,
    rawBytes,
    modifiedBytes,
    addedPaths,
    removedPaths,
    changedPaths,
    truncated,
  };
}

function assertToken(value: string, field: string): void {
  if (typeof value !== "string" || !SAFE_ID_RE.test(value)) {
    throw new Error(`invalid hook_verdicts ${field}`);
  }
}

function assertLaneKey(value: string): void {
  if (
    typeof value !== "string"
    || value.length === 0
    || value.length > MAX_LANE_KEY_LENGTH
    || /[\r\n\0]/.test(value)
  ) {
    throw new Error("invalid hook_verdicts laneKey");
  }
}

function assertNonNegativeInt(value: number, field: string): void {
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new Error(`invalid hook_verdicts ${field}`);
  }
}

function assertVerdictAction(value: string): asserts value is HookVerdictAction {
  if (value !== "allow" && value !== "block" && value !== "modify") {
    throw new Error("invalid hook_verdicts verdict");
  }
}

function assertSha256(value: string, field: string): void {
  if (typeof value !== "string" || !SHA256_HEX_RE.test(value)) {
    throw new Error(`invalid hook_verdicts ${field}`);
  }
}

function validateDiffSummary(summary: HookVerdictDiffSummary): string {
  assertToken(summary.hookId, "diffSummary.hookId");
  assertNonNegativeInt(summary.rawBytes, "diffSummary.rawBytes");
  assertNonNegativeInt(summary.modifiedBytes, "diffSummary.modifiedBytes");
  const normalized: HookVerdictDiffSummary = {
    hookId: summary.hookId,
    rawBytes: summary.rawBytes,
    modifiedBytes: summary.modifiedBytes,
    addedPaths: summary.addedPaths.slice(0, MAX_DIFF_PATHS).map(sanitizeDiffPath),
    removedPaths: summary.removedPaths.slice(0, MAX_DIFF_PATHS).map(sanitizeDiffPath),
    changedPaths: summary.changedPaths.slice(0, MAX_DIFF_PATHS).map(sanitizeDiffPath),
    truncated: Boolean(summary.truncated),
  };
  return JSON.stringify(normalized);
}

function normalizeNewVerdict(verdict: NewHookVerdictRecord): {
  record: NewHookVerdictRecord;
  diffSummaryJson: string | null;
} {
  assertLaneKey(verdict.laneKey);
  assertNonNegativeInt(verdict.seq, "seq");
  assertToken(verdict.invocationId, "invocationId");
  assertToken(verdict.hookId, "hookId");
  assertVerdictAction(verdict.verdict);
  assertNonNegativeInt(verdict.durationMs, "durationMs");
  assertSha256(verdict.rawSha256, "rawSha256");
  assertNonNegativeInt(verdict.createdMs, "createdMs");

  let modifiedSha256: string | null = null;
  if (verdict.modifiedSha256 !== null) {
    assertSha256(verdict.modifiedSha256, "modifiedSha256");
    modifiedSha256 = verdict.modifiedSha256;
  }
  const reason = verdict.reason === null ? null : sanitizeVerdictReason(verdict.reason);
  const diffSummaryJson = verdict.diffSummary ? validateDiffSummary(verdict.diffSummary) : null;
  const parsedDiff = diffSummaryJson ? (JSON.parse(diffSummaryJson) as HookVerdictDiffSummary) : null;

  return {
    record: {
      laneKey: verdict.laneKey,
      seq: verdict.seq,
      invocationId: verdict.invocationId,
      hookId: verdict.hookId,
      verdict: verdict.verdict,
      reason,
      timedOut: Boolean(verdict.timedOut),
      durationMs: verdict.durationMs,
      rawSha256: verdict.rawSha256,
      modifiedSha256,
      diffSummary: parsedDiff,
      createdMs: verdict.createdMs,
    },
    diffSummaryJson,
  };
}

function readSafeDiffSummary(json: string): HookVerdictDiffSummary | null {
  try {
    return JSON.parse(validateDiffSummary(JSON.parse(json) as HookVerdictDiffSummary)) as HookVerdictDiffSummary;
  } catch {
    return null;
  }
}

function mapRow(row: Record<string, unknown>): HookVerdictRecord {
  const verdict = String(row.verdict);
  assertVerdictAction(verdict);
  return {
    id: Number(row.id),
    laneKey: String(row.lane_key),
    seq: Number(row.seq),
    invocationId: String(row.invocation_id),
    hookId: String(row.hook_id),
    verdict,
    // Historical rows may predate boundary sanitization. Public reads must apply
    // the same policy even if unsafe diagnostics were already present on disk.
    reason: sanitizeVerdictReason(row.reason),
    timedOut: Number(row.timed_out) === 1,
    durationMs: Number(row.duration_ms),
    rawSha256: String(row.raw_sha256),
    modifiedSha256: row.modified_sha256 === null || row.modified_sha256 === undefined
      ? null
      : String(row.modified_sha256),
    diffSummary: typeof row.diff_summary_json === "string"
      ? readSafeDiffSummary(row.diff_summary_json)
      : null,
    createdMs: Number(row.created_ms),
  };
}

/** Durable gateway_hook_verdicts repository backed by nexus.db (portable BIGINT sequence IDs). */
export class GatewayHookVerdictRepo implements HookVerdictStore {
  constructor(private readonly db: Pick<Client, "execute">) {}

  async recordVerdict(verdict: NewHookVerdictRecord): Promise<HookVerdictRecord> {
    const { record, diffSummaryJson } = normalizeNewVerdict(verdict);
    const id = await allocateDurableSequenceId(this.db, "gateway_hook_verdicts");
    await this.db.execute({
      sql: `INSERT INTO gateway_hook_verdicts (
              id, lane_key, seq, invocation_id, hook_id, verdict, reason,
              timed_out, duration_ms, raw_sha256, modified_sha256, diff_summary_json, created_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      args: [
        id,
        record.laneKey,
        record.seq,
        record.invocationId,
        record.hookId,
        record.verdict,
        record.reason,
        record.timedOut ? 1 : 0,
        record.durationMs,
        record.rawSha256,
        record.modifiedSha256,
        diffSummaryJson,
        record.createdMs,
      ],
    });
    return {
      id,
      ...record,
    };
  }

  async listByLane(
    laneKey: string,
    options: { afterSeq?: number; limit?: number } = {},
  ): Promise<HookVerdictRecord[]> {
    assertLaneKey(laneKey);
    const afterSeq = options.afterSeq ?? 0;
    assertNonNegativeInt(afterSeq, "afterSeq");
    const bounded = Math.max(1, Math.min(500, Math.trunc(options.limit ?? 100)));
    const result = await this.db.execute({
      sql: `SELECT id, lane_key, seq, invocation_id, hook_id, verdict, reason,
                   timed_out, duration_ms, raw_sha256, modified_sha256, diff_summary_json, created_ms
            FROM gateway_hook_verdicts
            WHERE lane_key = ? AND seq > ?
            ORDER BY seq ASC, id ASC
            LIMIT ?`,
      args: [laneKey, afterSeq, bounded],
    });
    return result.rows.map(row => mapRow(row as Record<string, unknown>));
  }

  async listByHook(hookId: string, limit = 100): Promise<HookVerdictRecord[]> {
    assertToken(hookId, "hookId");
    const bounded = Math.max(1, Math.min(500, Math.trunc(limit)));
    const result = await this.db.execute({
      sql: `SELECT id, lane_key, seq, invocation_id, hook_id, verdict, reason,
                   timed_out, duration_ms, raw_sha256, modified_sha256, diff_summary_json, created_ms
            FROM gateway_hook_verdicts
            WHERE hook_id = ?
            ORDER BY created_ms DESC, id DESC
            LIMIT ?`,
      args: [hookId, bounded],
    });
    return result.rows.map(row => mapRow(row as Record<string, unknown>));
  }

  async listRecent(limit = 100): Promise<HookVerdictRecord[]> {
    const bounded = Math.max(1, Math.min(500, Math.trunc(limit)));
    const result = await this.db.execute({
      sql: `SELECT id, lane_key, seq, invocation_id, hook_id, verdict, reason,
                   timed_out, duration_ms, raw_sha256, modified_sha256, diff_summary_json, created_ms
            FROM gateway_hook_verdicts
            ORDER BY id DESC
            LIMIT ?`,
      args: [bounded],
    });
    return result.rows.map(row => mapRow(row as Record<string, unknown>));
  }
}

/** Ephemeral in-memory hook_verdicts store for standalone unit tests. */
export class InMemoryHookVerdictRepo implements HookVerdictStore {
  private readonly rows: HookVerdictRecord[] = [];
  private nextId = 1;

  async recordVerdict(verdict: NewHookVerdictRecord): Promise<HookVerdictRecord> {
    const { record } = normalizeNewVerdict(verdict);
    const entry: HookVerdictRecord = {
      id: this.nextId++,
      ...record,
      diffSummary: record.diffSummary ? structuredClone(record.diffSummary) : null,
    };
    this.rows.push(entry);
    return structuredClone(entry);
  }

  async listByLane(
    laneKey: string,
    options: { afterSeq?: number; limit?: number } = {},
  ): Promise<HookVerdictRecord[]> {
    assertLaneKey(laneKey);
    const afterSeq = options.afterSeq ?? 0;
    const bounded = Math.max(1, Math.min(500, Math.trunc(options.limit ?? 100)));
    return this.rows
      .filter(r => r.laneKey === laneKey && r.seq > afterSeq)
      .sort((a, b) => (a.seq - b.seq) || (a.id - b.id))
      .slice(0, bounded)
      .map(r => structuredClone(r));
  }

  async listByHook(hookId: string, limit = 100): Promise<HookVerdictRecord[]> {
    assertToken(hookId, "hookId");
    const bounded = Math.max(1, Math.min(500, Math.trunc(limit)));
    return this.rows
      .filter(r => r.hookId === hookId)
      .sort((a, b) => (b.createdMs - a.createdMs) || (b.id - a.id))
      .slice(0, bounded)
      .map(r => structuredClone(r));
  }

  async listRecent(limit = 100): Promise<HookVerdictRecord[]> {
    const bounded = Math.max(1, Math.min(500, Math.trunc(limit)));
    return this.rows
      .slice(-bounded)
      .reverse()
      .map(r => structuredClone(r));
  }
}

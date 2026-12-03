import { z } from "zod";
import {
  RuntimeSupervisionReason, RuntimeSupervisionState,
  type RuntimeSupervisionReport,
} from "@shared/types";

const safeCounter = z.number().int().min(0).max(Number.MAX_SAFE_INTEGER);
const u32 = z.number().int().min(0).max(0xffff_ffff);
const optional = <T extends z.ZodType>(schema: T) => z.preprocess(value => value === null ? undefined : value, schema.optional());
const supervisionReport = z.object({
  revision: safeCounter.min(1),
  state: z.enum(RuntimeSupervisionState),
  restartAttempts: u32,
  attemptLimit: u32.min(1),
  updatedAtMs: safeCounter,
  nextRetryAtMs: optional(safeCounter),
  reason: optional(z.enum(RuntimeSupervisionReason)),
}).strict().refine(value => value.nextRetryAtMs === undefined || value.state === RuntimeSupervisionState.Backoff);

/** Closed, bounded daemon observation; never derives presence or model evidence. */
export function parseRuntimeSupervisionReport(value: unknown): RuntimeSupervisionReport {
  return supervisionReport.parse(value);
}

export function readStoredSupervisionReport(revision: unknown, json: unknown): RuntimeSupervisionReport | undefined {
  if (revision === 0 && json === null) return undefined;
  if (typeof revision !== "number" || !Number.isSafeInteger(revision) || revision < 1 || typeof json !== "string") {
    throw new Error("invalid stored supervision report/revision pair");
  }
  const report = parseRuntimeSupervisionReport(JSON.parse(json));
  if (report.revision !== revision) throw new Error("stored supervision report revision mismatch");
  return report;
}

const ownerId = z.string().min(1).refine(value => !/^\p{White_Space}*$/u.test(value)
  && !/[\uD800-\uDFFF\p{Cc}]/u.test(value) && new TextEncoder().encode(value).length <= 1024);
const change = z.object({ agentId: ownerId, runtimeId: ownerId, supervisionReport }).strict();

export function parseRuntimeSupervisionChange(value: unknown) {
  return change.parse(value);
}

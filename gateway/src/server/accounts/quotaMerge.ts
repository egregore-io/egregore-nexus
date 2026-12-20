/**
 * Merge observed runtime & proxy quota windows (`modelReport.telemetry.quota`) into
 * Gateway `/api/v1/accounts` responses and persist last-observed windows into the
 * installed accounts provider so Lens usage meters remain populated across reloads
 * and idle periods (T-1511).
 */
import type { Client } from "@libsql/client";
import type { QuotaWindow, RuntimeModelReport } from "@shared/types";
import { canonicalRuntimes } from "@server/read/canonical";
import type { AccountView, AccountsProviderPort, AllowanceWindow } from "./provider";

export const USAGE_STALE_AFTER_MS = 15 * 60_000;
const MAX_PERSIST_CACHE_ENTRIES = 512;

/** Deduplicates background `recordObservedUsage` persistence per `(accountId -> observedAtMs)`. */
const lastPersistedObservedAt = new Map<string, number>();

export function clearQuotaPersistCacheForTests(): void {
  lastPersistedObservedAt.clear();
}

export function normalizeAccountHarness(raw: string | undefined | null): string {
  const clean = (raw ?? "").trim().toLowerCase();
  if (clean === "agy") return "antigravity";
  return clean;
}

function toEpochMs(ts: number): number {
  if (!Number.isFinite(ts) || ts <= 0) return 0;
  // Heuristic: timestamps below 1e12 are Unix seconds; >= 1e12 are milliseconds.
  return ts < 1_000_000_000_000 ? Math.round(ts * 1000) : Math.round(ts);
}

function parseIsoMs(raw: string | null | undefined): number {
  if (!raw) return 0;
  const parsed = Date.parse(raw);
  return Number.isFinite(parsed) ? parsed : 0;
}

function roundTenth(n: number): number {
  return Math.round(Math.min(100, Math.max(0, n)) * 10) / 10;
}

function labelForQuotaWindow(w: QuotaWindow): { label: string; weekly: boolean } {
  const idLower = w.windowId.trim().toLowerCase();
  const secs = typeof w.windowSeconds === "number" && w.windowSeconds > 0 ? w.windowSeconds : undefined;
  const weekly =
    (secs !== undefined && secs >= 7 * 86_400) ||
    idLower.includes("week") ||
    idLower.includes("7d") ||
    idLower.includes("seven-day") ||
    idLower.includes("seven_day");

  if (weekly) {
    return { label: "Weekly", weekly: true };
  }
  if (secs !== undefined) {
    if (secs >= 3600 && secs % 3600 === 0) {
      return { label: `${secs / 3600}h`, weekly: false };
    }
    if (secs >= 60 && secs % 60 === 0) {
      return { label: `${secs / 60}m`, weekly: false };
    }
  }
  if (idLower === "five-hour" || idLower === "five_hour" || idLower === "5h") {
    return { label: "5h", weekly: false };
  }
  if (idLower === "primary" || idLower.endsWith("/primary")) {
    return { label: "Session", weekly: false };
  }
  if (idLower === "secondary" || idLower.endsWith("/secondary")) {
    return { label: "Weekly", weekly: true };
  }
  return { label: w.windowId.trim().slice(0, 64) || "Quota", weekly: false };
}

function percentLeftForQuotaWindow(w: QuotaWindow): number | null {
  if (typeof w.remainingPercent === "number" && Number.isFinite(w.remainingPercent)) {
    return roundTenth(w.remainingPercent);
  }
  if (typeof w.usedPercent === "number" && Number.isFinite(w.usedPercent)) {
    return roundTenth(100 - w.usedPercent);
  }
  if (
    typeof w.remaining === "number" &&
    typeof w.limit === "number" &&
    Number.isFinite(w.remaining) &&
    Number.isFinite(w.limit) &&
    w.limit > 0
  ) {
    return roundTenth((w.remaining / w.limit) * 100);
  }
  if (
    typeof w.used === "number" &&
    typeof w.limit === "number" &&
    Number.isFinite(w.used) &&
    Number.isFinite(w.limit) &&
    w.limit > 0
  ) {
    return roundTenth((1 - w.used / w.limit) * 100);
  }
  return null;
}

export function quotaObservationToAllowanceWindows(
  report: RuntimeModelReport | undefined,
): { windows: AllowanceWindow[]; observedAtMs: number; accountRef?: string } | null {
  const slot = report?.telemetry?.quota;
  if (!slot || slot.status !== "observed" || !slot.observation) return null;
  const obs = slot.observation;
  if (!Array.isArray(obs.windows) || obs.windows.length === 0) return null;

  const windows: AllowanceWindow[] = [];
  for (const w of obs.windows.slice(0, 16)) {
    const { label, weekly } = labelForQuotaWindow(w);
    const percentLeft = percentLeftForQuotaWindow(w);
    const resetsMs = typeof w.resetsAt === "number" ? toEpochMs(w.resetsAt) : 0;
    const resetsAt = resetsMs > 0 ? new Date(resetsMs).toISOString() : null;
    windows.push({ label, weekly, percentLeft, resetsAt });
  }
  if (windows.length === 0) return null;

  const observedAtMs = toEpochMs(obs.metadata.observedAt);
  const accountRef =
    slot.accountRef?.trim() || report?.telemetry?.usage?.accountRef?.trim() || undefined;
  return { windows, observedAtMs, accountRef };
}

export interface RuntimeQuotaSource {
  agentId: string;
  harness: string;
  modelReport?: RuntimeModelReport;
}

/**
 * Pure merge of observed runtime/proxy quota windows into `AccountView[]`:
 * Strictly keyed by immutable `account_ref` (`telemetry.quota.accountRef` or
 * `telemetry.usage.accountRef` === `account.id`, resolved at observation time).
 * Never guesses by provider/harness or current agent alone — multiple accounts
 * can share a provider and even the same label (T-1511).
 *
 * Returns updated accounts plus the list of freshly merged observations to persist.
 */
export function mergeRuntimeQuotaObservations<T extends AccountView>(
  accounts: readonly T[],
  runtimes: readonly RuntimeQuotaSource[],
  nowMs = Date.now(),
): {
  accounts: T[];
  toPersist: Array<{ accountId: string; windows: AllowanceWindow[]; observedAt: string; observedAtMs: number }>;
} {
  if (accounts.length === 0) {
    return { accounts: [], toPersist: [] };
  }

  // Index accounts strictly by immutable account ID (`acc_<ulid>`).
  const byId = new Map<string, number>();
  accounts.forEach((acc, idx) => {
    byId.set(acc.id, idx);
  });

  // Collect the freshest observation matched strictly by immutable `accountRef`.
  const bestByIdx = new Map<
    number,
    { windows: AllowanceWindow[]; observedAtMs: number }
  >();

  for (const rt of runtimes) {
    const extracted = quotaObservationToAllowanceWindows(rt.modelReport);
    if (!extracted || !extracted.accountRef) continue;

    const targetIdx = byId.get(extracted.accountRef);
    if (targetIdx === undefined) continue;
    const prev = bestByIdx.get(targetIdx);
    if (!prev || extracted.observedAtMs >= prev.observedAtMs) {
      bestByIdx.set(targetIdx, {
        windows: extracted.windows,
        observedAtMs: extracted.observedAtMs,
      });
    }
  }

  const toPersist: Array<{
    accountId: string;
    windows: AllowanceWindow[];
    observedAt: string;
    observedAtMs: number;
  }> = [];

  const merged = accounts.map((acc, idx): T => {
    const storedWindows = acc.usage?.windows ?? [];
    const storedObservedMs = parseIsoMs(acc.usage?.observedAt);
    const observed = bestByIdx.get(idx);

    const useObserved =
      observed !== undefined &&
      (storedWindows.length === 0 || observed.observedAtMs > storedObservedMs);

    if (useObserved && observed) {
      const observedAtIso =
        observed.observedAtMs > 0
          ? new Date(observed.observedAtMs).toISOString()
          : new Date(nowMs).toISOString();
      const effectiveMs = observed.observedAtMs > 0 ? observed.observedAtMs : nowMs;
      const stale = nowMs - effectiveMs > USAGE_STALE_AFTER_MS;

      toPersist.push({
        accountId: acc.id,
        windows: observed.windows,
        observedAt: observedAtIso,
        observedAtMs: effectiveMs,
      });

      return {
        ...acc,
        usage: {
          windows: observed.windows,
          observedAt: observedAtIso,
          stale,
        },
      };
    }

    // Recompute staleness on persisted usage so UI accurately flags aged cached windows.
    if (storedObservedMs > 0) {
      const stale = Boolean(acc.usage?.stale) || nowMs - storedObservedMs > USAGE_STALE_AFTER_MS;
      if (stale !== Boolean(acc.usage?.stale)) {
        return {
          ...acc,
          usage: {
            windows: storedWindows,
            observedAt: acc.usage?.observedAt ?? null,
            stale,
          },
        };
      }
    }

    return acc;
  });

  return { accounts: merged, toPersist };
}

/**
 * Enrich `accounts` with observed runtime quota windows from Gateway's canonical DB and
 * persist any newly observed windows back into `provider` (deduplicated, non-blocking).
 */
export async function enrichAccountsWithObservedQuota<T extends AccountView>(
  accounts: readonly T[],
  options: {
    canonicalDb?: () => Promise<Client> | Client;
    provider?: AccountsProviderPort;
    nowMs?: number;
  },
): Promise<T[]> {
  if (accounts.length === 0 || !options.canonicalDb) {
    return [...accounts];
  }
  let runtimes: RuntimeQuotaSource[];
  try {
    const db = await options.canonicalDb();
    runtimes = await canonicalRuntimes(db, { includeStopped: true });
  } catch {
    return [...accounts];
  }

  const { accounts: merged, toPersist } = mergeRuntimeQuotaObservations(
    accounts,
    runtimes,
    options.nowMs ?? Date.now(),
  );

  const persistFn = options.provider?.recordObservedUsage;
  if (persistFn && toPersist.length > 0) {
    for (const item of toPersist) {
      const prevPersisted = lastPersistedObservedAt.get(item.accountId) ?? 0;
      if (item.observedAtMs <= prevPersisted) continue;
      if (lastPersistedObservedAt.size >= MAX_PERSIST_CACHE_ENTRIES) {
        const oldestKey = lastPersistedObservedAt.keys().next().value;
        if (oldestKey !== undefined) lastPersistedObservedAt.delete(oldestKey);
      }
      lastPersistedObservedAt.set(item.accountId, item.observedAtMs);
      void persistFn(item.accountId, item.windows, item.observedAt).catch(() => {
        // Best-effort persistence (e.g. older plugin binary without recordObservedUsage);
        // allow retry on a future read if the write failed transiently.
        if (lastPersistedObservedAt.get(item.accountId) === item.observedAtMs) {
          lastPersistedObservedAt.delete(item.accountId);
        }
      });
    }
  }

  return merged;
}

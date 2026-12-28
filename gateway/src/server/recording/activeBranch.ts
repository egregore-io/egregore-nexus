/**
 * T-1174: Active-branch pruning for saved Gateway recording history pages.
 *
 * Claude Code's append-only JSONL transcript retains an orphaned `user` row when a pre-token
 * turn is cancelled/rewound and replaced by a sibling carrying the same `parentUuid`. The
 * Claude forwarder stamps `parentUuid` (and `supersedesClientMessageId` on split-pass edits)
 * on emitted `user_input` records. Because PACT storage is immutable, this stateless filter
 * drops superseded `user_input` siblings at history-read time so Lens shows only the active
 * branch both live and in history across Gateway restarts.
 */

interface UserInputLineage {
  clientMessageId?: string;
  parentUuid?: string;
  supersedesClientMessageId?: string;
}

export interface HistoryPageLike {
  records: unknown[];
  has_after?: boolean;
  after?: string | null;
}

function asObj(value: unknown): Record<string, unknown> | null {
  return value && typeof value === "object" && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : null;
}

function nonEmptyString(value: unknown): string | undefined {
  if (typeof value !== "string") return undefined;
  const trimmed = value.trim();
  return trimmed.length > 0 ? trimmed : undefined;
}

function extractUserInputDataFromDocument(doc: unknown): Record<string, unknown> | null {
  const obj = asObj(doc);
  if (!obj || obj.kind !== "user_input") return null;
  return asObj(obj.data);
}

/**
 * Extract `user_input` lineage metadata from a validated PACT history entry across all three
 * recording schemas (`hook.v1`, `processing.v1`, `evidence.v1`).
 */
export function extractUserInputLineage(entry: unknown): UserInputLineage | null {
  const entryObj = asObj(entry);
  if (!entryObj) return null;
  const record = asObj(entryObj.record);
  const payload = asObj(record?.payload);
  let data: Record<string, unknown> | null = null;

  // 1. nexus.recording.hook.v1 (inline `payload.event` or decoded `entry.hook`)
  const hookEvent = asObj(payload?.event) ?? asObj(entryObj.hook);
  if (hookEvent) {
    data = extractUserInputDataFromDocument(hookEvent.document);
  }

  // 2. nexus.recording.processing.v1 (`payload.handoff` or decoded `entry.processing`)
  if (!data) {
    const handoff = asObj(payload?.handoff) ?? asObj(entryObj.processing);
    const prepared = asObj(handoff?.prepared);
    if (prepared) {
      data = extractUserInputDataFromDocument(prepared.originalDocument);
    }
  }

  // 3. nexus.recording.evidence.v1 (`payload.envelope.event`)
  if (!data) {
    const envelope = asObj(payload?.envelope);
    const ev = asObj(envelope?.event);
    if (ev && ev.kind === "user_input") {
      data = asObj(ev.data);
    }
  }

  if (!data) return null;

  const clientMessageId =
    nonEmptyString(data.clientMessageId) ?? nonEmptyString(data.client_message_id);
  const parentUuid = nonEmptyString(data.parentUuid);
  const supersedesClientMessageId = nonEmptyString(data.supersedesClientMessageId);
  if (!clientMessageId && !parentUuid && !supersedesClientMessageId) {
    return null;
  }
  return { clientMessageId, parentUuid, supersedesClientMessageId };
}

/**
 * Returns true if the final record in `page.records` is a `user_input` carrying a `parentUuid`
 * or `clientMessageId` that could be superseded by the immediate next record across a `before`
 * pagination boundary.
 */
export function trailingEntryNeedsSuccessorPeek(page: HistoryPageLike): boolean {
  if (!Array.isArray(page.records) || page.records.length === 0) return false;
  const last = page.records[page.records.length - 1];
  const lineage = extractUserInputLineage(last);
  return Boolean(lineage?.parentUuid);
}

/**
 * Filter out any `user_input` record superseded by a strictly later `user_input` record with the
 * same `parentUuid` or matching `supersedesClientMessageId`. Preserves strictly increasing
 * `(revision, ordinal)` order and leaves every retained record untouched verbatim.
 */
export function pruneSupersededUserInputs<T extends HistoryPageLike>(
  page: T,
  successorEntry?: unknown,
): T {
  if (!Array.isArray(page.records) || page.records.length === 0) return page;

  const lineages = page.records.map(entry => extractUserInputLineage(entry));
  const supersededClientIds = new Set<string>();
  const latestIndexByParentUuid = new Map<string, number>();

  for (let i = 0; i < lineages.length; i++) {
    const info = lineages[i];
    if (!info) continue;
    if (info.supersedesClientMessageId) {
      supersededClientIds.add(info.supersedesClientMessageId);
    }
    if (info.parentUuid) {
      latestIndexByParentUuid.set(info.parentUuid, i);
    }
  }

  if (successorEntry !== undefined) {
    const nextInfo = extractUserInputLineage(successorEntry);
    if (nextInfo) {
      if (nextInfo.supersedesClientMessageId) {
        supersededClientIds.add(nextInfo.supersedesClientMessageId);
      }
      if (nextInfo.parentUuid) {
        latestIndexByParentUuid.set(nextInfo.parentUuid, Number.POSITIVE_INFINITY);
      }
    }
  }

  if (supersededClientIds.size === 0 && latestIndexByParentUuid.size === 0) {
    return page;
  }

  let pruned = false;
  const kept: unknown[] = [];
  for (let i = 0; i < page.records.length; i++) {
    const info = lineages[i];
    if (info) {
      const droppedByCid = Boolean(
        info.clientMessageId && supersededClientIds.has(info.clientMessageId),
      );
      const droppedByParent = Boolean(
        info.parentUuid && (latestIndexByParentUuid.get(info.parentUuid) ?? i) > i,
      );
      if (droppedByCid || droppedByParent) {
        pruned = true;
        continue;
      }
    }
    kept.push(page.records[i]);
  }

  return pruned ? { ...page, records: kept } : page;
}

const MAX_ORDINAL_PER_REVISION = 16384;

function extractDocumentData(entry: unknown): Record<string, unknown> | null {
  const entryObj = asObj(entry);
  if (!entryObj) return null;
  const record = asObj(entryObj.record);
  const payload = asObj(record?.payload);

  const hookEvent = asObj(payload?.event) ?? asObj(entryObj.hook);
  const hookDoc = asObj(hookEvent?.document);
  if (hookDoc && asObj(hookDoc.data)) return asObj(hookDoc.data);

  const handoff = asObj(payload?.handoff) ?? asObj(entryObj.processing);
  const prepared = asObj(handoff?.prepared);
  const origDoc = asObj(prepared?.originalDocument);
  if (origDoc && asObj(origDoc.data)) return asObj(origDoc.data);

  const envelope = asObj(payload?.envelope);
  const ev = asObj(envelope?.event);
  if (ev && asObj(ev.data)) return asObj(ev.data);

  return null;
}

function positiveInt(value: unknown): number | undefined {
  const n = typeof value === "number" ? value : Number(value);
  return Number.isSafeInteger(n) && n > 0 ? n : undefined;
}

/**
 * Attach authoritative `stepNumber` / `stepId` / `turnId` (and helper fields) to every entry of a
 * PACT history page on read.
 *
 * - Recorded entries that already carry `stepNumber` keep their exact live-stamped values.
 * - Legacy unnumbered PACT entries get a deterministic read-only `stepNumber` derived purely from
 *   PACT's `(revision, ordinal)` order (`(revision - 1) * 16384 + ordinal + 1`), identical on every
 *   read and across pagination boundaries without rewriting any legacy PACT files.
 */
export function attachStepNumbersToHistoryPage<T extends HistoryPageLike>(page: T): T {
  if (!Array.isArray(page.records) || page.records.length === 0) return page;
  const enriched = page.records.map((entry, idx) => {
    const entryObj = asObj(entry);
    if (!entryObj) return entry;
    const data = extractDocumentData(entryObj);
    const recordedStepNumber = positiveInt(data?.stepNumber ?? data?.step_number ?? entryObj.stepNumber);
    const stepId = nonEmptyString(data?.stepId ?? data?.step_id ?? entryObj.stepId);
    const turnId = nonEmptyString(data?.turnId ?? data?.turn_id ?? entryObj.turnId);
    const helperId = nonEmptyString(data?.helperId ?? data?.helper_id ?? entryObj.helperId);
    const parentTurnId = nonEmptyString(data?.parentTurnId ?? data?.parent_turn_id ?? entryObj.parentTurnId);

    const rev = positiveInt(entryObj.revision);
    const ord = typeof entryObj.ordinal === "number" && Number.isSafeInteger(entryObj.ordinal) && entryObj.ordinal >= 0
      ? entryObj.ordinal
      : undefined;
    const stepNumber = recordedStepNumber ?? (
      rev !== undefined && ord !== undefined
        ? (rev - 1) * MAX_ORDINAL_PER_REVISION + ord + 1
        : idx + 1
    );

    return {
      ...entryObj,
      stepNumber,
      ...(stepId ? { stepId } : {}),
      ...(turnId ? { turnId } : {}),
      ...(helperId ? { helperId } : {}),
      ...(parentTurnId ? { parentTurnId } : {}),
    };
  });
  return { ...page, records: enriched };
}

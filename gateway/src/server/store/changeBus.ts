type ChangeListener = (revision: number) => void;

export interface WaitForChangeOptions {
  timeoutMs: number;
  signal?: AbortSignal;
}

/**
 * Process-local invalidation signal for Gateway projections.
 *
 * Durable truth stays in SQLite; this bus only avoids polling after a committed
 * repository write. A missed signal is harmless because every reader carries a
 * durable cursor and performs a bounded read before waiting again.
 */
export class GatewayChangeBus {
  private readonly revisions = new Map<string, number>();
  private readonly listeners = new Map<string, Set<ChangeListener>>();
  private readonly waiters = new Map<string, number>();

  subscribe(key: string, listener: ChangeListener): () => void {
    const listeners = this.listeners.get(key) ?? new Set<ChangeListener>();
    listeners.add(listener);
    this.listeners.set(key, listeners);
    return () => {
      listeners.delete(listener);
      if (listeners.size === 0) this.listeners.delete(key);
    };
  }

  publish(key: string): number {
    const revision = (this.revisions.get(key) ?? 0) + 1;
    this.revisions.set(key, revision);
    for (const listener of [...(this.listeners.get(key) ?? [])]) {
      listener(revision);
    }
    return revision;
  }

  revision(key: string): number {
    return this.revisions.get(key) ?? 0;
  }

  waiterCount(key: string): number {
    return this.waiters.get(key) ?? 0;
  }

  waitForChange(
    key: string,
    afterRevision: number,
    options: WaitForChangeOptions,
  ): Promise<number> {
    const afterRevisions = new Map<string, number>([[key, afterRevision]]);
    return this.waitForAnyChange([key], afterRevisions, options).then(() => this.revision(key));
  }

  waitForAnyChange(
    keys: readonly string[],
    afterRevisions: ReadonlyMap<string, number>,
    options: WaitForChangeOptions,
  ): Promise<void> {
    const uniqueKeys = [...new Set(keys.filter((key) => key.length > 0))];
    if (uniqueKeys.length === 0 || options.signal?.aborted) {
      return Promise.resolve();
    }
    for (const key of uniqueKeys) {
      if (this.revision(key) > (afterRevisions.get(key) ?? 0)) {
        return Promise.resolve();
      }
    }

    for (const key of uniqueKeys) {
      this.waiters.set(key, this.waiterCount(key) + 1);
    }
    return new Promise((resolve) => {
      let settled = false;
      let timer: ReturnType<typeof setTimeout> | undefined;
      const unsubscribes: Array<() => void> = [];
      const finish = () => {
        if (settled) return;
        settled = true;
        if (timer) clearTimeout(timer);
        for (const unsubscribe of unsubscribes) unsubscribe();
        options.signal?.removeEventListener("abort", finish);
        for (const key of uniqueKeys) {
          const remaining = this.waiterCount(key) - 1;
          if (remaining > 0) this.waiters.set(key, remaining);
          else this.waiters.delete(key);
        }
        resolve();
      };
      for (const key of uniqueKeys) {
        unsubscribes.push(this.subscribe(key, finish));
      }
      options.signal?.addEventListener("abort", finish, { once: true });
      timer = setTimeout(finish, Math.max(0, options.timeoutMs));
    });
  }
}

/** One invalidation bus for the Gateway process. Durable state remains in SQLite. */
export const gatewayChangeBus = new GatewayChangeBus();
